# -*- coding: utf-8 -*-
"""
Microservice client for MQTT-based RPC smart IoT devices on the edge.
Compatible with the C++ Microservice / MicroserviceClient wire protocol.

@author: mrbluesky125
"""

from __future__ import annotations

from dataclasses import dataclass, field
from email.utils import formatdate
import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from .protocol import (
    CALL_PUBLISH_TOPIC,
    CONFIG_PUBLISH_TOPIC,
    CONFIG_SUBSCRIBE_TOPIC,
    ERROR_SUBSCRIBE_TOPIC,
    NOTIFICATIONS_SUBSCRIBE_TOPIC,
    NOTIFY_PUBLISH_TOPIC,
    REGEXP_CONFIG,
    REGEXP_ERROR,
    REGEXP_NOTIFICATION,
    REGEXP_RESULT,
    RESULT_SUBSCRIBE_TOPIC,
    ErrorCode,
    PayloadInput,
    _to_bytes,
    create_mqtt_client,
    create_uuid,
    extract_rc,
    is_payload_json,
    json_to_payload,
    payload_to_json,
    resolve_broker_host,
    resolve_broker_port,
)

logger = logging.getLogger(__name__)

HEARTBEAT_WATCHDOG_SECONDS = 3.0
DEAD_SERVICE_TIMEOUT_SECONDS = 5.0
WATCHDOG_POLL_INTERVAL_SECONDS = 0.1


@dataclass
class _PendingCall:
    method: str
    is_json: bool
    sync: bool
    deadline: float
    event: threading.Event = field(default_factory=threading.Event)
    has_result: bool = False
    result: Any = None
    has_error: bool = False
    error: Optional[Dict[str, Any]] = None


class MicroserviceClient:
    def __init__(
        self,
        serviceName: str = "",
        broker: Optional[str] = None,
        port: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        async_mode: bool = False,
        connect_timeout: float = 5.0,
    ) -> None:
        self._serviceName = serviceName
        self._brokerip = resolve_broker_host(broker, default="localhost")
        self._port = resolve_broker_port(port, default=1883)
        self._username = username
        self._password = password
        self._connect_timeout = connect_timeout

        self._clientId = create_uuid()
        self._config: Dict[str, Any] = {}
        self._serviceDoc: Dict[str, Any] = {}
        self._serviceMap: Dict[str, Dict[str, Any]] = {}
        self._last_contact_monotonic: Dict[str, float] = {}
        self._last_heartbeat_monotonic: Optional[float] = None

        self._lock = threading.RLock()
        self._pendingRequests: Dict[str, _PendingCall] = {}
        self._last_error: Optional[Dict[str, Any]] = None

        self._connected = False
        self._service_connected = False
        self._started = False
        self._connect_rc: Optional[int] = None
        self._async = bool(async_mode)

        self._connected_event = threading.Event()
        self._disconnected_event = threading.Event()
        self._disconnected_event.set()
        self._service_connected_event = threading.Event()
        self._watchdog_stop_event = threading.Event()
        self._watchdog_thread: Optional[threading.Thread] = None

        # User callbacks
        self.on_connected: Optional[Callable[[], None]] = None
        self.on_disconnected: Optional[Callable[[], None]] = None
        self.on_service_connected_changed: Optional[Callable[[bool], None]] = None
        self.on_notification: Optional[Callable[[str, Any], None]] = None
        self.on_binaryNotification: Optional[Callable[[str, bytes], None]] = None
        self.on_result: Optional[Callable[[str, Any, str], None]] = None
        self.on_binaryResult: Optional[Callable[[str, bytes, str], None]] = None
        self.on_error: Optional[Callable[[str, Dict[str, Any], str], None]] = None
        self.on_service_added: Optional[Callable[[str, Dict[str, Any]], None]] = None
        self.on_service_removed: Optional[Callable[[str], None]] = None
        self.on_service_doc_changed: Optional[Callable[[Dict[str, Any]], None]] = None
        self.on_config_changed: Optional[Callable[[Dict[str, Any]], None]] = None

        self._mqttClient = self._build_mqtt_client()

    def _build_mqtt_client(self):
        prefix = self._serviceName if self._serviceName else "client"
        mqtt_client_id = f"{prefix}_{self._clientId}"
        client = create_mqtt_client(
            client_id=mqtt_client_id,
            username=self._username,
            password=self._password,
        )
        client.on_connect = self._on_connect_handler
        client.on_disconnect = self._on_disconnect_handler
        client.on_message = self._on_message_handler
        return client

    def __enter__(self) -> "MicroserviceClient":
        self.start()
        if not self._connected_event.wait(timeout=self._connect_timeout):
            self.stop()
            raise TimeoutError(
                f"Timed out waiting for connection to MQTT broker {self._brokerip}:{self._port}"
            )
        if not self._connected:
            rc = self._connect_rc
            self.stop()
            raise ConnectionError(
                f"Failed to connect to MQTT broker {self._brokerip}:{self._port} (rc={rc})"
            )
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.stop()

    def _set_service_connected(self, connected: bool) -> None:
        changed = False
        with self._lock:
            if self._service_connected != connected:
                self._service_connected = connected
                changed = True
                if connected:
                    self._service_connected_event.set()
                else:
                    self._service_connected_event.clear()

        if changed and self.on_service_connected_changed is not None:
            self._safe_invoke(self.on_service_connected_changed, connected)

    @staticmethod
    def _safe_invoke(callback: Callable[..., Any], *args: Any) -> None:
        try:
            callback(*args)
        except Exception:
            logger.exception("Unhandled exception in MicroserviceClient user callback")

    def _on_connect_handler(self, client, userdata, flags, reason_code, *extra) -> None:
        rc = extract_rc(reason_code)
        self._connect_rc = rc
        if rc != 0:
            logger.error("Failed to connect to MQTT broker %s:%s (rc=%s)", self._brokerip, self._port, rc)
            self._connected_event.set()
            return

        logger.info(
            "Connected to message broker %s:%s, subscribing to service topics...",
            self._brokerip,
            self._port,
        )
        self._connected = True
        self._disconnected_event.clear()

        svc = self._serviceName
        client.subscribe(RESULT_SUBSCRIBE_TOPIC.format(service=svc), qos=0)
        client.subscribe(ERROR_SUBSCRIBE_TOPIC.format(service=svc), qos=0)
        client.subscribe(NOTIFICATIONS_SUBSCRIBE_TOPIC.format(service=svc), qos=0)
        client.subscribe(CONFIG_SUBSCRIBE_TOPIC.format(service=svc), qos=0)

        self._connected_event.set()

        # Request immediate heartbeat from concrete target service (MQTT 3.1.1 forbids wildcards in PUBLISH topics)
        if "+" not in svc and "#" not in svc:
            self._publish_notify("discovery", json_to_payload(None))

        if self.on_connected is not None:
            self._safe_invoke(self.on_connected)

    def _on_disconnect_handler(self, client, userdata, *args) -> None:
        rc = extract_rc(args[1]) if len(args) >= 2 else (extract_rc(args[0]) if args else 0)
        self._connected = False
        self._connected_event.clear()
        self._disconnected_event.set()
        logger.info("Disconnected from message broker (rc=%s)", rc)

        self._set_service_connected(False)
        self._fail_all_pending_calls(ErrorCode.TIMEOUT, "Disconnected from MQTT broker.")

        if self.on_disconnected is not None:
            self._safe_invoke(self.on_disconnected)

    def _on_message_handler(self, client, userdata, msg) -> None:
        topic = msg.topic
        payload: bytes = bytes(msg.payload)

        # In wildcard discovery mode ("+"), only process heartbeat and offline lifecycle events
        if (
            self._serviceName == "+"
            and not topic.endswith("/heartbeat")
            and not topic.endswith("/offline")
        ):
            return

        if not topic.endswith("/heartbeat"):
            logger.debug("Message on topic %s received.", topic)

        match_result = REGEXP_RESULT.match(topic)
        if match_result:
            svc_name, call_id, target_client_id = match_result.groups()
            if target_client_id != self._clientId:
                return
            logger.debug("Result %s from %s", call_id, svc_name)
            self._on_result_received(call_id, payload)
            return

        match_error = REGEXP_ERROR.match(topic)
        if match_error:
            svc_name, call_id, target_client_id = match_error.groups()
            if target_client_id != self._clientId:
                return
            logger.debug("Error %s from %s", call_id, svc_name)
            parsed = payload_to_json(payload)
            error_obj = (
                parsed
                if isinstance(parsed, dict)
                else {"code": int(ErrorCode.INVALID_REQUEST), "message": str(parsed)}
            )
            self._on_error_received(call_id, error_obj)
            return

        match_notification = REGEXP_NOTIFICATION.match(topic)
        if match_notification:
            svc_name, method_name = match_notification.groups()
            if method_name == "heartbeat":
                self._on_heartbeat_handler(svc_name, method_name, payload_to_json(payload))
                return
            if method_name == "offline":
                self._on_service_offline(svc_name)
                return

            if is_payload_json(payload):
                params = payload_to_json(payload)
                logger.debug("JSON notification %s from %s", method_name, svc_name)
                if self.on_notification is not None:
                    self._safe_invoke(self.on_notification, method_name, params)
            else:
                logger.debug("Binary notification %s from %s", method_name, svc_name)
                if self.on_binaryNotification is not None:
                    self._safe_invoke(self.on_binaryNotification, method_name, payload)
            return

        match_config = REGEXP_CONFIG.match(topic)
        if match_config:
            svc_name, config_key = match_config.groups()
            if svc_name == self._serviceName and is_payload_json(payload):
                with self._lock:
                    new_cfg = dict(self._config)
                    new_cfg[config_key] = payload_to_json(payload)
                self.setConfig(new_cfg)

    def _on_heartbeat_handler(self, service_name: str, method_name: str, params: Any) -> None:
        if method_name != "heartbeat":
            return

        now = time.monotonic()
        raw_doc = dict(params) if isinstance(params, dict) else {}
        detected_doc = dict(raw_doc)
        detected_doc["lastContact"] = formatdate(localtime=True)

        with self._lock:
            service_existed = service_name in self._serviceMap
            self._serviceMap[service_name] = detected_doc
            self._last_contact_monotonic[service_name] = now
            if self._serviceName == "+" or service_name == self._serviceName:
                self._last_heartbeat_monotonic = now

        if not service_existed:
            logger.info("New service %s available!", service_name)
            if self.on_service_added is not None:
                self._safe_invoke(self.on_service_added, service_name, dict(detected_doc))

        if self._serviceName == "+" or service_name == self._serviceName:
            self._set_service_connected(True)

        if service_name != self._serviceName:
            return

        self.setServiceDoc(raw_doc)

    def _on_service_offline(self, service_name: str) -> None:
        with self._lock:
            removed = service_name in self._serviceMap
            self._serviceMap.pop(service_name, None)
            self._last_contact_monotonic.pop(service_name, None)
            empty_map = not self._serviceMap

        if removed and self.on_service_removed is not None:
            self._safe_invoke(self.on_service_removed, service_name)

        if service_name == self._serviceName or (self._serviceName == "+" and empty_map):
            self._set_service_connected(False)

    def _on_result_received(self, call_id: str, payload: bytes) -> None:
        with self._lock:
            pending = self._pendingRequests.pop(call_id, None)
            if pending is None:
                logger.warning("Unknown/timed out reply (ID: %s) received.", call_id)
                return

            value: Any = payload_to_json(payload) if pending.is_json else payload
            pending.result = value
            pending.has_result = True
            pending.event.set()

        if pending.is_json:
            if self.on_result is not None:
                self._safe_invoke(self.on_result, pending.method, value, call_id)
        else:
            if self.on_binaryResult is not None:
                self._safe_invoke(self.on_binaryResult, pending.method, payload, call_id)

    def _on_error_received(self, call_id: str, error_object: Dict[str, Any]) -> None:
        with self._lock:
            self._last_error = error_object
            pending = self._pendingRequests.pop(call_id, None)
            if pending is None:
                logger.warning("Error to an unknown call id (%s) received.", call_id)
                return

            pending.error = error_object
            pending.has_error = True
            pending.event.set()

        logger.warning("Method %s returned with an error: %s", pending.method, error_object)
        if self.on_error is not None:
            self._safe_invoke(self.on_error, pending.method, error_object, call_id)

    def _fail_all_pending_calls(self, error_code: ErrorCode, message: str) -> None:
        with self._lock:
            call_ids = list(self._pendingRequests.keys())

        for call_id in call_ids:
            self._on_error_received(
                call_id,
                {"code": int(error_code), "message": message},
            )

    def _watchdog_loop(self) -> None:
        while not self._watchdog_stop_event.wait(WATCHDOG_POLL_INTERVAL_SECONDS):
            now = time.monotonic()
            expired_async_ids: List[str] = []
            dead_services: List[str] = []
            heartbeat_timed_out = False

            with self._lock:
                for call_id, pending in self._pendingRequests.items():
                    if not pending.sync and now >= pending.deadline:
                        expired_async_ids.append(call_id)

                for svc, last_seen in self._last_contact_monotonic.items():
                    if now - last_seen > DEAD_SERVICE_TIMEOUT_SECONDS:
                        dead_services.append(svc)

                for svc in dead_services:
                    self._last_contact_monotonic.pop(svc, None)
                    self._serviceMap.pop(svc, None)

                if (
                    self._service_connected
                    and self._last_heartbeat_monotonic is not None
                    and (now - self._last_heartbeat_monotonic) > HEARTBEAT_WATCHDOG_SECONDS
                ):
                    heartbeat_timed_out = True

            for call_id in expired_async_ids:
                self._on_error_received(
                    call_id,
                    {"code": int(ErrorCode.TIMEOUT), "message": "Method call timed out."},
                )

            for svc in dead_services:
                logger.info("Removing dead service %s from service list...", svc)
                if self.on_service_removed is not None:
                    self._safe_invoke(self.on_service_removed, svc)

            if heartbeat_timed_out:
                logger.info(
                    "No heartbeat from service %s for the last %.1f seconds received!",
                    self._serviceName,
                    HEARTBEAT_WATCHDOG_SECONDS,
                )
                self._set_service_connected(False)

    # --- Properties / Getters & Setters ---

    def brokerip(self) -> str:
        return self._brokerip

    def broker(self) -> str:
        return self._brokerip

    def setBroker(self, broker: str) -> None:
        if self._brokerip == broker:
            return
        self._brokerip = broker
        self._restart_if_started()

    def port(self) -> int:
        return self._port

    def setPort(self, port: int) -> None:
        port = int(port)
        if self._port == port:
            return
        self._port = port
        self._restart_if_started()

    def clientId(self) -> str:
        return self._clientId

    def serviceName(self) -> str:
        return self._serviceName

    def setServiceName(self, serviceName: str) -> None:
        if self._serviceName == serviceName:
            return
        self._serviceName = serviceName
        self._restart_if_started()

    def serviceDoc(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self._serviceDoc)

    def setServiceDoc(self, serviceDoc: Dict[str, Any]) -> None:
        cleaned = dict(serviceDoc) if isinstance(serviceDoc, dict) else {}
        cleaned.pop("lastContact", None)

        with self._lock:
            if self._serviceDoc == cleaned:
                return
            self._serviceDoc = cleaned

        logger.info("Heartbeat / service doc from %s updated!", self._serviceName)
        cfg = cleaned.get("config")
        if isinstance(cfg, dict):
            self.setConfig(cfg)

        if self.on_service_doc_changed is not None:
            self._safe_invoke(self.on_service_doc_changed, dict(cleaned))

    def config(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self._config)

    def setConfig(self, config: Dict[str, Any]) -> None:
        cleaned = dict(config) if isinstance(config, dict) else {}
        with self._lock:
            if self._config == cleaned:
                return
            self._config = cleaned

        if self.on_config_changed is not None:
            self._safe_invoke(self.on_config_changed, dict(cleaned))

    def isAsync(self) -> bool:
        return bool(self._async)

    def setAsync(self, async_mode: bool) -> None:
        self._async = bool(async_mode)

    def isRunning(self) -> bool:
        return self._connected

    def isConnected(self) -> bool:
        with self._lock:
            return self._service_connected

    def isRequestPending(self) -> bool:
        with self._lock:
            return bool(self._pendingRequests)

    def serviceList(self) -> List[str]:
        with self._lock:
            return sorted(self._serviceMap.keys())

    def serviceMap(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            return {k: dict(v) for k, v in self._serviceMap.items()}

    def lastError(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            return dict(self._last_error) if self._last_error is not None else None

    def waitForService(self, timeout: float = 5.0) -> bool:
        """Wait until at least one heartbeat from the target service is received."""
        return self._service_connected_event.wait(timeout=max(0.0, timeout))

    # --- RPC & Notification Methods ---

    def _publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False) -> None:
        if not self._connected:
            logger.warning("Skipping publish to %s: MQTT client not connected.", topic)
            return
        if "+" in topic or "#" in topic:
            logger.warning("Skipping publish to wildcard topic %s.", topic)
            return
        self._mqttClient.publish(topic, payload, qos=qos, retain=retain)

    def _publish_call(self, method_name: str, payload: bytes, call_id: str) -> None:
        topic = CALL_PUBLISH_TOPIC.format(
            service=self._serviceName,
            method=method_name,
            client_id=self._clientId,
            call_id=call_id,
        )
        self._publish(topic, payload, qos=0, retain=False)
        logger.debug("Call sent to %s", topic)

    def _publish_notify(self, method_name: str, payload: bytes) -> None:
        topic = NOTIFY_PUBLISH_TOPIC.format(
            service=self._serviceName,
            method=method_name,
            client_id=self._clientId,
        )
        self._publish(topic, payload, qos=0, retain=False)
        logger.debug("Notify sent to %s", topic)

    def _execute_call(
        self,
        method_name: str,
        payload: bytes,
        is_json: bool,
        timeout: float,
    ) -> Any:
        if not self._connected:
            logger.warning("Unable to call remote method (%s). Not connected.", method_name)
            with self._lock:
                self._last_error = {
                    "code": int(ErrorCode.TIMEOUT),
                    "message": "Not connected to MQTT broker.",
                }
            return None

        call_id = create_uuid()
        async_call = bool(self._async)
        effective_timeout = max(0.001, float(timeout))
        pending = _PendingCall(
            method=method_name,
            is_json=is_json,
            sync=not async_call,
            deadline=time.monotonic() + effective_timeout,
        )

        with self._lock:
            self._last_error = None
            self._pendingRequests[call_id] = pending

        self._publish_call(method_name, payload, call_id)

        if async_call:
            return call_id

        try:
            signaled = pending.event.wait(timeout=effective_timeout)
            if not signaled:
                timeout_err = {
                    "code": int(ErrorCode.TIMEOUT),
                    "message": "Method call timed out.",
                }
                self._on_error_received(call_id, timeout_err)
                return None

            if pending.has_error:
                return None
            if pending.has_result:
                return pending.result
            return None
        finally:
            with self._lock:
                self._pendingRequests.pop(call_id, None)

    def callMethod(self, methodName: str, params: Any = None, timeout: float = 1.0) -> Any:
        payload = json_to_payload(params)
        return self._execute_call(methodName, payload, is_json=True, timeout=timeout)

    def callBinaryMethod(
        self, methodName: str, params: PayloadInput = b"", timeout: float = 1.0
    ) -> Optional[bytes]:
        payload = _to_bytes(params)
        return self._execute_call(methodName, payload, is_json=False, timeout=timeout)

    def notify(self, methodName: str, params: Any = None) -> None:
        self._publish_notify(methodName, json_to_payload(params))

    def binaryNotify(self, methodName: str, payload: PayloadInput) -> None:
        self._publish_notify(methodName, _to_bytes(payload))

    def saveConfigValue(self, key: str, value: Any) -> None:
        topic = CONFIG_PUBLISH_TOPIC.format(service=self._serviceName, key=key)
        self._publish(topic, json_to_payload(value), qos=0, retain=True)
        logger.debug("Config value set for %s", key)

    # --- Lifecycle ---

    def _restart_if_started(self) -> None:
        if not self._started:
            return
        self.stop()
        if self._serviceName:
            self._mqttClient = self._build_mqtt_client()
            self.start()

    def start(self) -> None:
        if not self._serviceName:
            logger.warning("No service name given, set service name first!")
            return
        if not self._brokerip:
            raise ValueError("No MQTT broker host configured!")

        if self._started:
            return

        logger.info("Connecting to MQTT broker %s:%s...", self._brokerip, self._port)
        self._started = True
        self._connect_rc = None
        self._connected_event.clear()

        self._watchdog_stop_event.clear()
        self._watchdog_thread = threading.Thread(
            target=self._watchdog_loop,
            name=f"MicroserviceClientWatchdog-{self._clientId[:8]}",
            daemon=True,
        )
        self._watchdog_thread.start()

        self._mqttClient.connect(self._brokerip, self._port)
        self._mqttClient.loop_start()

    def stop(self) -> None:
        self._started = False
        self._watchdog_stop_event.set()
        if self._watchdog_thread is not None and self._watchdog_thread.is_alive():
            if threading.current_thread() is not self._watchdog_thread:
                self._watchdog_thread.join(timeout=1.0)
        self._watchdog_thread = None

        self._set_service_connected(False)
        self._fail_all_pending_calls(ErrorCode.TIMEOUT, "Client stopped.")

        if self._connected:
            self._mqttClient.disconnect()
            self._disconnected_event.wait(timeout=min(2.0, self._connect_timeout))
        self._mqttClient.loop_stop()
