# -*- coding: utf-8 -*-
"""Unit and real-broker integration tests for C++ wire-protocol compatibility."""

from __future__ import annotations

import shutil
import socket
import subprocess
import tempfile
import threading
import time
from typing import List, Tuple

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


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture(scope="module")
def mosquitto_broker():
    mosquitto_bin = shutil.which("mosquitto")
    if not mosquitto_bin:
        pytest.skip("mosquitto binary not installed")

    port = _free_tcp_port()
    with tempfile.NamedTemporaryFile("w", suffix=".conf", delete=False) as cfg:
        cfg.write(f"listener {port} 127.0.0.1\nallow_anonymous true\n")
        cfg_path = cfg.name

    proc = subprocess.Popen(
        [mosquitto_bin, "-c", cfg_path],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                if probe.connect_ex(("127.0.0.1", port)) == 0:
                    break
            time.sleep(0.05)
        else:
            raise RuntimeError("Mosquitto broker failed to start in time")

        yield ("127.0.0.1", port)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()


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


# --- Integration Tests over Real MQTT Broker (C++ Wire Protocol) ---


def test_wire_topics_and_cpp_mock_service(mosquitto_broker):
    """Simulate a C++ Microservice on raw MQTT topics and verify Python MicroserviceClient."""
    host, port = mosquitto_broker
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


def test_end_to_end_python_service_and_client_features(mosquitto_broker):
    host, port = mosquitto_broker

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
            assert discovery_client.waitForService(2.0) is True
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
                assert watcher.waitForService(2.0)
                assert "tempSvc" in watcher.serviceList()
            assert removed_event.wait(2.0)
            assert "tempSvc" not in watcher.serviceList()
