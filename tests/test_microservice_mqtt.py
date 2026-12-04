# -*- coding: utf-8 -*-
"""Unit and TCP MQTT v3.1.1 broker integration tests for C++ wire-protocol compatibility."""

from __future__ import annotations

import socket
import struct
import threading
import time
from typing import Dict, List, Optional, Tuple

import pytest

from microservicemqtt import (
    ErrorCode,
    Microservice,
    MicroserviceClient,
    create_uuid,
    is_payload_json,
    json_to_payload,
    payload_to_json,
)
from microservicemqtt.protocol import create_mqtt_client


def _mqtt_topic_matches(sub_filter: str, topic: str) -> bool:
    """MQTT 3.1.1 topic wildcard matcher supporting '+' and '#'."""
    f_parts = sub_filter.split("/")
    t_parts = topic.split("/")

    for idx, f_part in enumerate(f_parts):
        if f_part == "#":
            return True
        if idx >= len(t_parts):
            return False
        if f_part != "+" and f_part != t_parts[idx]:
            return False

    return len(f_parts) == len(t_parts)


def _encode_remaining_length(length: int) -> bytes:
    out = bytearray()
    while True:
        encoded = length % 128
        length //= 128
        if length > 0:
            encoded |= 0x80
        out.append(encoded)
        if length == 0:
            break
    return bytes(out)


def _read_exact(sock: socket.socket, n: int) -> Optional[bytes]:
    buf = bytearray()
    while len(buf) < n:
        try:
            chunk = sock.recv(n - len(buf))
        except OSError:
            return None
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def _read_packet(sock: socket.socket) -> Optional[Tuple[int, bytes]]:
    first = _read_exact(sock, 1)
    if not first:
        return None
    header = first[0]
    multiplier = 1
    rem_len = 0
    while True:
        digit_b = _read_exact(sock, 1)
        if not digit_b:
            return None
        digit = digit_b[0]
        rem_len += (digit & 0x7F) * multiplier
        if (digit & 0x80) == 0:
            break
        multiplier *= 128
    body = _read_exact(sock, rem_len) if rem_len > 0 else b""
    if body is None:
        return None
    return header, body


def _read_utf8(buf: bytes, offset: int) -> Tuple[str, int]:
    (slen,) = struct.unpack_from("!H", buf, offset)
    offset += 2
    return buf[offset : offset + slen].decode("utf-8"), offset + slen


def _read_bytes_field(buf: bytes, offset: int) -> Tuple[bytes, int]:
    (blen,) = struct.unpack_from("!H", buf, offset)
    offset += 2
    return buf[offset : offset + blen], offset + blen


def _build_publish_packet(topic: str, payload: bytes, retain: bool = False) -> bytes:
    topic_bytes = topic.encode("utf-8")
    body = struct.pack("!H", len(topic_bytes)) + topic_bytes + payload
    flags = 0x31 if retain else 0x30
    return bytes([flags]) + _encode_remaining_length(len(body)) + body


class _ClientConn:
    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.send_lock = threading.Lock()
        self.subscriptions: List[str] = []
        self.will: Optional[Tuple[str, bytes, bool]] = None
        self.clean_disconnect = False

    def send(self, data: bytes) -> None:
        with self.send_lock:
            try:
                self.sock.sendall(data)
            except OSError:
                pass


class _MiniMqttBroker:
    """Self-contained local TCP MQTT v3.1.1 broker for deterministic CI tests on any OS."""

    def __init__(self) -> None:
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind(("127.0.0.1", 0))
        self._server.listen(32)
        self.host = "127.0.0.1"
        self.port = int(self._server.getsockname()[1])

        self._lock = threading.Lock()
        self._clients: List[_ClientConn] = []
        self._retained: Dict[str, bytes] = {}
        self._running = True
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()

    def close(self) -> None:
        self._running = False
        try:
            self._server.close()
        except OSError:
            pass
        with self._lock:
            clients = list(self._clients)
        for c in clients:
            try:
                c.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                c.sock.close()
            except OSError:
                pass
        self._accept_thread.join(timeout=2.0)

    def _accept_loop(self) -> None:
        while self._running:
            try:
                conn, _ = self._server.accept()
            except OSError:
                break
            client = _ClientConn(conn)
            with self._lock:
                self._clients.append(client)
            threading.Thread(target=self._client_loop, args=(client,), daemon=True).start()

    def _broadcast(self, topic: str, payload: bytes, retain: bool = False) -> None:
        with self._lock:
            if retain:
                if payload:
                    self._retained[topic] = payload
                else:
                    self._retained.pop(topic, None)
            recipients = [
                c
                for c in self._clients
                if any(_mqtt_topic_matches(flt, topic) for flt in c.subscriptions)
            ]

        pkt = _build_publish_packet(topic, payload, retain=False)
        for c in recipients:
            c.send(pkt)

    def _client_loop(self, client: _ClientConn) -> None:
        try:
            while self._running:
                pkt = _read_packet(client.sock)
                if pkt is None:
                    break
                header, body = pkt
                pkt_type = header >> 4

                if pkt_type == 1:  # CONNECT
                    _, offset = _read_utf8(body, 0)  # protocol name
                    offset += 1  # protocol level
                    connect_flags = body[offset]
                    offset += 1
                    offset += 2  # keepalive
                    _, offset = _read_utf8(body, offset)  # client_id
                    if connect_flags & 0x04:  # Will flag
                        will_topic, offset = _read_utf8(body, offset)
                        will_msg, offset = _read_bytes_field(body, offset)
                        will_retain = bool(connect_flags & 0x20)
                        client.will = (will_topic, will_msg, will_retain)
                    client.send(b"\x20\x02\x00\x00")  # CONNACK accepted

                elif pkt_type == 3:  # PUBLISH
                    retain = bool(header & 0x01)
                    qos = (header >> 1) & 0x03
                    topic, offset = _read_utf8(body, 0)
                    if qos > 0:
                        (pkt_id,) = struct.unpack_from("!H", body, offset)
                        offset += 2
                        if qos == 1:
                            client.send(struct.pack("!BBH", 0x40, 2, pkt_id))  # PUBACK
                    payload = body[offset:]
                    self._broadcast(topic, payload, retain=retain)

                elif pkt_type == 8:  # SUBSCRIBE
                    (pkt_id,) = struct.unpack_from("!H", body, 0)
                    offset = 2
                    ack_codes = bytearray()
                    new_filters: List[str] = []
                    while offset < len(body):
                        flt, offset = _read_utf8(body, offset)
                        req_qos = body[offset]
                        offset += 1
                        ack_codes.append(min(req_qos, 1))
                        new_filters.append(flt)

                    with self._lock:
                        for flt in new_filters:
                            if flt not in client.subscriptions:
                                client.subscriptions.append(flt)
                        retained_matches = [
                            (t, p)
                            for t, p in self._retained.items()
                            if any(_mqtt_topic_matches(flt, t) for flt in new_filters)
                        ]

                    suback_body = struct.pack("!H", pkt_id) + bytes(ack_codes)
                    client.send(b"\x90" + _encode_remaining_length(len(suback_body)) + suback_body)
                    for r_topic, r_payload in retained_matches:
                        client.send(_build_publish_packet(r_topic, r_payload, retain=True))

                elif pkt_type == 10:  # UNSUBSCRIBE
                    (pkt_id,) = struct.unpack_from("!H", body, 0)
                    client.send(struct.pack("!BBH", 0xB0, 2, pkt_id))

                elif pkt_type == 12:  # PINGREQ
                    client.send(b"\xd0\x00")

                elif pkt_type == 14:  # DISCONNECT
                    client.clean_disconnect = True
                    break
        finally:
            with self._lock:
                if client in self._clients:
                    self._clients.remove(client)
            try:
                client.sock.close()
            except OSError:
                pass
            if not client.clean_disconnect and client.will is not None:
                w_topic, w_msg, w_retain = client.will
                self._broadcast(w_topic, w_msg, retain=w_retain)


@pytest.fixture(scope="module")
def mqtt_broker():
    broker = _MiniMqttBroker()
    try:
        yield (broker.host, broker.port)
    finally:
        broker.close()


# --- Unit Tests: Wire Format & Defaults ---


def test_cpp_json_payload_encoding_and_detection():
    # Exact 1-element compact JSON array wire format matching Qt QJsonDocument::Compact
    assert json_to_payload(None) == b"[null]"
    assert json_to_payload(True) == b"[true]"
    assert json_to_payload(42) == b"[42]"
    assert json_to_payload("hello") == b'["hello"]'
    assert json_to_payload({"a": 1, "b": "x"}) == b'[{"a":1,"b":"x"}]'
    assert json_to_payload([1, 2, 3]) == b"[[1,2,3]]"

    for sample in [None, True, False, 0, 42, "äöü", {"k": "v"}, [1, 2]]:
        encoded = json_to_payload(sample)
        assert is_payload_json(encoded) is True
        assert payload_to_json(encoded) == sample

    # Multi-element top-level arrays and arbitrary binary data must be treated as binary, matching C++
    assert is_payload_json(b"[1,2]") is False
    assert is_payload_json(b"[]") is False
    assert is_payload_json(b'{"jsonrpc":"2.0"}') is False
    assert is_payload_json(b"\x00\x01\x02\xff") is False
    assert is_payload_json(b"[NaN]") is False


def test_defaults_broker_localhost_and_auth_none(monkeypatch):
    monkeypatch.delenv("BROKER_IP", raising=False)
    monkeypatch.delenv("BROKER_PORT", raising=False)
    monkeypatch.delenv("BROKER_USERNAME", raising=False)
    monkeypatch.delenv("BROKER_PASSWORD", raising=False)

    client = MicroserviceClient("testSvc")
    assert client.broker() == "localhost"
    assert client.port() == 1883
    assert client._mqttClient.username in ("None", b"None")
    assert client._mqttClient.password in ("None", b"None")

    svc = Microservice("testSvc")
    assert svc.brokerip() == "localhost"
    assert svc.port() == 1883
    assert svc._mqttClient.username in ("None", b"None")
    assert svc._mqttClient.password in ("None", b"None")


def test_unregister_single_map_does_not_raise():
    svc = Microservice("unregisterTest")
    svc.registerMethod("onlyJson", lambda p: p)
    svc.registerBinaryMethod("onlyBin", lambda b: b)

    svc.unregister("onlyJson")
    svc.unregister("onlyBin")
    svc.unregister("neverRegistered")
    assert "onlyJson" not in svc.listMethods("json")
    assert "onlyBin" not in svc.listMethods("binary")


# --- Integration Tests over Real TCP MQTT Broker (C++ Wire Protocol) ---


def test_wire_topics_and_cpp_mock_service(mqtt_broker):
    """Simulate a C++ Microservice on raw MQTT topics and verify Python MicroserviceClient."""
    host, port = mqtt_broker
    observed: List[Tuple[str, bytes]] = []
    ready = threading.Event()

    cpp_sim = create_mqtt_client(f"cpp_sim_{create_uuid()[:8]}")

    def on_connect(client, userdata, flags, reason_code, *extra):
        client.subscribe("microservice/cppService/#", qos=0)
        client.subscribe("microservice/+/notify/#", qos=0)
        ready.set()

    def on_message(client, userdata, msg):
        topic = msg.topic
        payload = bytes(msg.payload)
        observed.append((topic, payload))

        parts = topic.split("/")
        # microservice/cppService/notify/discovery/<clientId>
        if len(parts) == 5 and parts[2] == "notify" and parts[3] == "discovery":
            hb = {
                "rpcMethods": ["add", "returnNull"],
                "rpcMethods_binary": ["echoBin"],
                "type": "cpp-unit",
                "config": {"gain": 7},
            }
            client.publish(
                "microservice/cppService/notification/heartbeat",
                json_to_payload(hb),
            )
        # microservice/cppService/call/<method>/<clientId>/<callId>
        elif len(parts) == 6 and parts[2] == "call":
            _, svc_name, _, method, client_id, call_id = parts
            if method == "add":
                # Verify no extra fields leaked into payload: must be exact [{"a":2,"b":5}]
                assert payload == b'[{"a":2,"b":5}]'
                params = payload_to_json(payload)
                res_payload = json_to_payload(params["a"] + params["b"])
                client.publish(f"microservice/{svc_name}/result/{call_id}/{client_id}", res_payload)
            elif method == "returnNull":
                client.publish(f"microservice/{svc_name}/result/{call_id}/{client_id}", b"[null]")
            elif method == "echoBin":
                client.publish(f"microservice/{svc_name}/result/{call_id}/{client_id}", payload[::-1])
            else:
                err_payload = json_to_payload(
                    {"code": -32601, "message": f"JSON method not found:{method}"}
                )
                client.publish(f"microservice/{svc_name}/error/{call_id}/{client_id}", err_payload)

    cpp_sim.on_connect = on_connect
    cpp_sim.on_message = on_message
    cpp_sim.connect(host, port)
    cpp_sim.loop_start()
    assert ready.wait(2.0)

    try:
        errors_seen = []
        with MicroserviceClient("cppService", broker=host, port=port) as client:
            client.on_error = lambda m, err, cid: errors_seen.append((m, err, cid))

            assert client.waitForService(timeout=2.0) is True
            assert client.isConnected() is True
            assert client.serviceDoc()["type"] == "cpp-unit"
            assert client.config() == {"gain": 7}

            # Synchronous JSON call
            assert client.callMethod("add", {"a": 2, "b": 5}, timeout=1.0) == 7

            # Legitimate None (null) return value must NOT time out
            t0 = time.monotonic()
            res_null = client.callMethod("returnNull", None, timeout=1.0)
            elapsed = time.monotonic() - t0
            assert res_null is None
            assert client.lastError() is None
            assert elapsed < 0.5

            # Binary call
            bin_res = client.callBinaryMethod("echoBin", b"\x01\x02\x03\xff", timeout=1.0)
            assert bin_res == b"\xff\x03\x02\x01"

            # Error from C++ service on error/# topic returns immediately without waiting for timeout
            t0 = time.monotonic()
            missing_res = client.callMethod("doesNotExist", {"x": 1}, timeout=2.0)
            elapsed = time.monotonic() - t0
            assert missing_res is None
            assert elapsed < 0.5
            assert client.lastError() is not None
            assert client.lastError()["code"] == int(ErrorCode.UNKNOWN_PROCEDURE)
            assert len(errors_seen) == 1
            assert errors_seen[0][0] == "doesNotExist"
    finally:
        cpp_sim.disconnect()
        cpp_sim.loop_stop()


def test_end_to_end_python_service_and_client_features(mqtt_broker):
    host, port = mqtt_broker

    received_notifies = []
    received_bin_notifies = []
    notify_event = threading.Event()
    bin_notify_event = threading.Event()

    client_notifies = []
    client_bin_notifies = []
    client_notify_event = threading.Event()
    client_bin_notify_event = threading.Event()

    async_results = []
    async_event = threading.Event()

    with Microservice("sensorSvc", broker=host, port=port) as service:
        service.setType("sensor")
        service.setConfig({"rate": 10})
        service.registerMethod("multiply", lambda p: p["x"] * p["y"], "int(object)")
        service.registerMethod("explode", lambda p: (_ for _ in ()).throw(RuntimeError("boom")))
        service.registerBinaryMethod("emptyBin", lambda b: b"")

        def on_notify(client_id, method, params):
            if method != "discovery":
                received_notifies.append((client_id, method, params))
                notify_event.set()

        def on_bin_notify(client_id, method, data):
            received_bin_notifies.append((client_id, method, data))
            bin_notify_event.set()

        service.on_notify = on_notify
        service.on_binaryNotify = on_bin_notify

        with (
            MicroserviceClient("+", broker=host, port=port) as discovery_client,
            MicroserviceClient("sensorSvc", broker=host, port=port) as client,
        ):
            assert discovery_client.waitForService(2.5) is True
            assert "sensorSvc" in discovery_client.serviceList()
            assert "multiply" in discovery_client.serviceMap()["sensorSvc"]["rpcMethods"]

            assert client.waitForService(2.0) is True

            # Built-in C++ methods on Python Microservice
            assert client.callMethod("ping", "pong") == "pong"
            assert client.callMethod("getSignature", "multiply") == "int(object)"
            assert "multiply" in client.callMethod("listMethods", "json")
            assert "emptyBin" in client.callMethod("listMethods", "binary")
            assert client.callMethod("getConfig") == {"rate": 10}
            assert len(client.callMethod("requestRandomBytes", 16)) == 16
            assert client.callBinaryMethod("requestRandomBinBytes", b"12") == b"x" * 12

            # Empty binary response is preserved as b"" (not None)
            assert client.callBinaryMethod("emptyBin", b"abc") == b""

            # Exception in callback yields INTERNAL_ERROR immediately
            assert client.callMethod("explode", {}) is None
            assert client.lastError()["code"] == int(ErrorCode.INTERNAL_ERROR)
            assert "boom" in client.lastError()["message"]

            # Async mode
            client.on_result = lambda m, res, cid: (async_results.append((m, res, cid)), async_event.set())
            client.setAsync(True)
            call_id = client.callMethod("multiply", {"x": 6, "y": 7})
            assert isinstance(call_id, str)
            assert async_event.wait(2.0)
            assert async_results[0] == ("multiply", 42, call_id)
            client.setAsync(False)

            # Client -> Server notifications (JSON & binary)
            client.notify("helloServer", {"msg": "hi"})
            assert notify_event.wait(2.0)
            assert received_notifies[0][1:] == ("helloServer", {"msg": "hi"})

            client.binaryNotify("rawChunk", b"\xde\xad\xbe\xef")
            assert bin_notify_event.wait(2.0)
            assert received_bin_notifies[0][1:] == ("rawChunk", b"\xde\xad\xbe\xef")

            # Server -> Client notifications (JSON & binary)
            client.on_notification = lambda m, p: (client_notifies.append((m, p)), client_notify_event.set())
            client.on_binaryNotification = lambda m, b: (
                client_bin_notifies.append((m, b)),
                client_bin_notify_event.set(),
            )
            service.sendNotification("tempAlert", {"celsius": 85.5})
            assert client_notify_event.wait(2.0)
            assert client_notifies[0] == ("tempAlert", {"celsius": 85.5})

            service.sendBinaryNotification("frame", b"\xaa\xbb")
            assert client_bin_notify_event.wait(2.0)
            assert client_bin_notifies[0] == ("frame", b"\xaa\xbb")

            # Config topic update (Client -> Server)
            cfg_updated = threading.Event()
            service.on_config_changed = lambda cfg: cfg_updated.set()
            client.saveConfigValue("threshold", 99)
            assert cfg_updated.wait(2.0)
            assert service.config()["threshold"] == 99

        # When service exits context manager, it sends offline notification -> verify cleanup
        removed_event = threading.Event()
        with MicroserviceClient("+", broker=host, port=port) as watcher:
            watcher.on_service_removed = lambda svc: removed_event.set() if svc == "tempSvc" else None
            with Microservice("tempSvc", broker=host, port=port):
                assert watcher.waitForService(2.5)
                assert "tempSvc" in watcher.serviceList()
            assert removed_event.wait(2.0)
            assert "tempSvc" not in watcher.serviceList()
