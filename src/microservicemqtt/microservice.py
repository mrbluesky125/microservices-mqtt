# -*- coding: utf-8 -*-
"""
Microservice server for MQTT-based RPC smart IoT devices on the edge.
Compatible with the C++ Microservice / MicroserviceClient wire protocol.

@author: mrbluesky125
"""

from __future__ import annotations

import inspect
import logging
import threading
from typing import Any, Callable, Dict, List, Optional

from .protocol import (
    CALL_SUBSCRIBE_TOPIC,
    CONFIG_SUBSCRIBE_TOPIC,
    ERROR_PUBLISH_TOPIC,
    NOTIFICATIONS_PUBLISH_TOPIC,
    NOTIFY_SUBSCRIBE_TOPIC,
    REGEXP_CALL,
    REGEXP_CONFIG,
    REGEXP_NOTIFY,
    RESULT_PUBLISH_TOPIC,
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

HEARTBEAT_INTERVAL_SECONDS = 1.0


class Microservice:
    def __init__(
        self,
        serviceName: str = "",
        broker: Optional[str] = None,
        port: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        connect_timeout: float = 5.0,
    ) -> None:
        self._serviceName = serviceName if serviceName else f"{create_uuid()}_SERVICE"
        self._brokerip = resolve_broker_host(broker, default="localhost")
        self._port = resolve_broker_port(port, default=1883)
        self._username = username
        self._password = password
        self._connect_timeout = connect_timeout

        self._type = "service"
        self._config: Dict[str, Any] = {}

        self._procedure_lock = threading.RLock()
        self._procedureMap: Dict[str, Callable[[Any], Any]] = {}
        self._binaryProcedureMap: Dict[str, Callable[[bytes], PayloadInput]] = {}
        self._signatureMap: Dict[str, str] = {}
        self._customSubscriptions: Dict[str, int] = {}

        self._connected = False
        self._started = False
        self._connect_rc: Optional[int] = None

        self._connected_event = threading.Event()
        self._disconnected_event = threading.Event()
        self._disconnected_event.set()
        self._heartbeat_stop_event = threading.Event()
        self._heartbeat_thread: Optional[threading.Thread] = None

        # User callbacks
        self.on_connected: Optional[Callable[[], None]] = None
        self.on_disconnected: Optional[Callable[[], None]] = None
        self.on_message: Optional[Callable[[str, bytes], None]] = None
        self.on_notify: Optional[Callable[..., None]] = None
        self.on_binaryNotify: Optional[Callable[..., None]] = None
        self.on_call: Optional[Callable[..., None]] = None
        self.on_binaryCall: Optional[Callable[..., None]] = None
        self.on_config_changed: Optional[Callable[[Dict[str, Any]], None]] = None

        mqtt_client_id = f"{self._serviceName}_{create_uuid()[:8]}"
        self._mqttClient = create_mqtt_client(
            client_id=mqtt_client_id,
            username=self._username,
            password=self._password,
        )
        self._mqttClient.will_set(
            NOTIFICATIONS_PUBLISH_TOPIC.format(service=self._serviceName, method="offline"),
            json_to_payload(True),
            qos=0,
            retain=False,
        )
        self._mqttClient.on_connect = self._on_connect_handler
        self._mqttClient.on_disconnect = self._on_disconnect_handler
        self._mqttClient.on_message = self._on_message_handler

        # Register safe built-in introspection & diagnostic methods (matching C++ Microservice)
        self.registerMethod("getConfig", self.getConfig, "object(null)")
        self.registerMethod("listMethods", self.listMethods, "array(null)")
        self.registerMethod("getSignature", self.getSignature, "string(string)")
        self.registerMethod("ping", self.ping, "string(string)")
        self.registerMethod("requestRandomBytes", self.requestRandomBytes, "hex(int)")
        self.registerBinaryMethod("requestRandomBinBytes", self.requestRandomBinBytes, "hex(int)")

    def __enter__(self) -> "Microservice":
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

    @staticmethod
    def _safe_invoke(callback: Callable[..., Any], *args: Any) -> None:
        try:
            sig = inspect.signature(callback)
            params = [
                p
                for p in sig.parameters.values()
                if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            ]
            has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values())
            if not has_varargs and len(params) < len(args):
                # Allow 2-arg (methodName, payload) as well as 3-arg (clientId, methodName, payload)
                callback(*args[-len(params) :] if params else ())
            else:
                callback(*args)
        except Exception:
            logger.exception("Unhandled exception in Microservice user callback")

    def _start_heartbeat_thread(self) -> None:
        self._stop_heartbeat_thread()
        self._heartbeat_stop_event.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"MicroserviceHeartbeat-{self._serviceName}",
            daemon=True,
        )
        self._heartbeat_thread.start()

    def _stop_heartbeat_thread(self) -> None:
        self._heartbeat_stop_event.set()
        if self._heartbeat_thread is not None and self._heartbeat_thread.is_alive():
            if threading.current_thread() is not self._heartbeat_thread:
                self._heartbeat_thread.join(timeout=1.0)
        self._heartbeat_thread = None

    def _heartbeat_loop(self) -> None:
        while not self._heartbeat_stop_event.wait(HEARTBEAT_INTERVAL_SECONDS):
            if self._connected:
                self.sendHeartbeat()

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

        client.subscribe(CALL_SUBSCRIBE_TOPIC.format(service=self._serviceName), qos=0)
        client.subscribe(NOTIFY_SUBSCRIBE_TOPIC.format(service="+"), qos=0)
        client.subscribe(CONFIG_SUBSCRIBE_TOPIC.format(service=self._serviceName), qos=0)
        with self._procedure_lock:
            custom_subs = dict(self._customSubscriptions)
        for topic, qos in custom_subs.items():
            client.subscribe(topic, qos=qos)

        self._connected_event.set()

        # Send initial heartbeat immediately upon connecting so clients discover the service without delay
        self.sendHeartbeat()
        self._start_heartbeat_thread()

        if self.on_connected is not None:
            self._safe_invoke(self.on_connected)

    def _on_disconnect_handler(self, client, userdata, *args) -> None:
        rc = extract_rc(args[1]) if len(args) >= 2 else (extract_rc(args[0]) if args else 0)
        self._connected = False
        self._connected_event.clear()
        self._disconnected_event.set()
        self._heartbeat_stop_event.set()
        logger.info("Disconnected from message broker (rc=%s)", rc)

        if self.on_disconnected is not None:
            self._safe_invoke(self.on_disconnected)

    def _on_message_handler(self, client, userdata, msg) -> None:
        topic = msg.topic
        payload: bytes = bytes(msg.payload)

        logger.debug("Message on topic %s received.", topic)
        if self.on_message is not None:
            self._safe_invoke(self.on_message, topic, payload)

        match_call = REGEXP_CALL.match(topic)
        if match_call:
            _, method_name, client_id, call_id = match_call.groups()
            logger.debug("Call %s from %s", method_name, client_id)
            self._on_call_received(payload, method_name, client_id, call_id)
            return

        match_notify = REGEXP_NOTIFY.match(topic)
        if match_notify:
            target_service, method_name, client_id = match_notify.groups()
            if target_service != "+" and target_service != self._serviceName:
                return
            logger.debug("Notify %s from %s", method_name, client_id)
            self._on_notify_received(payload, method_name, client_id)
            return

        match_config = REGEXP_CONFIG.match(topic)
        if match_config:
            target_service, config_key = match_config.groups()
            if target_service == self._serviceName:
                self._on_config_value_received(config_key, payload_to_json(payload))
            return

        with self._procedure_lock:
            has_custom = bool(self._customSubscriptions)
        if not has_custom:
            logger.warning("Invalid message on topic %s received.", topic)

    def _on_call_received(
        self, payload: bytes, method_name: str, client_id: str, call_id: str
    ) -> None:
        if not call_id:
            err = {
                "code": int(ErrorCode.INVALID_REQUEST),
                "message": "Invalid Request - no ID",
            }
            logger.warning("Error caused by %s -> %s", client_id, err["message"])
            self._publish_error(call_id, client_id, json_to_payload(err))
            return

        json_formatted = is_payload_json(payload)
        json_callback: Optional[Callable[[Any], Any]] = None
        binary_callback: Optional[Callable[[bytes], PayloadInput]] = None

        with self._procedure_lock:
            if json_formatted and method_name in self._procedureMap:
                json_callback = self._procedureMap[method_name]
            elif method_name in self._binaryProcedureMap:
                binary_callback = self._binaryProcedureMap[method_name]

        if json_callback is not None:
            params = payload_to_json(payload)
            if self.on_call is not None:
                self._safe_invoke(self.on_call, client_id, method_name, params)
            try:
                result = json_callback(params)
            except Exception as exc:
                logger.exception("Exception in RPC method %s", method_name)
                err = {"code": int(ErrorCode.INTERNAL_ERROR), "message": str(exc)}
                self._publish_error(call_id, client_id, json_to_payload(err))
                return

            self._publish_result(call_id, client_id, json_to_payload(result))
            return

        if binary_callback is not None:
            if self.on_binaryCall is not None:
                self._safe_invoke(self.on_binaryCall, client_id, method_name, payload)
            try:
                raw_result = binary_callback(payload)
                result_bytes = _to_bytes(raw_result)
            except Exception as exc:
                logger.exception("Exception in binary RPC method %s", method_name)
                err = {"code": int(ErrorCode.INTERNAL_ERROR), "message": str(exc)}
                self._publish_error(call_id, client_id, json_to_payload(err))
                return

            self._publish_result(call_id, client_id, result_bytes)
            return

        prefix = "JSON method not found:" if json_formatted else "Method not found:"
        err = {
            "code": int(ErrorCode.UNKNOWN_PROCEDURE),
            "message": f"{prefix}{method_name}",
        }
        logger.warning("Error caused by %s -> %s", client_id, err["message"])
        self._publish_error(call_id, client_id, json_to_payload(err))

    def _on_notify_received(self, payload: bytes, method_name: str, client_id: str) -> None:
        if is_payload_json(payload):
            params = payload_to_json(payload)
            if method_name == "discovery":
                self.sendHeartbeat()
            if self.on_notify is not None:
                self._safe_invoke(self.on_notify, client_id, method_name, params)
        else:
            if self.on_binaryNotify is not None:
                self._safe_invoke(self.on_binaryNotify, client_id, method_name, payload)

    def _on_config_value_received(self, config_key: str, config_value: Any) -> None:
        logger.info("Saving configuration value for %s...", config_key)
        with self._procedure_lock:
            updated = dict(self._config)
            updated[config_key] = config_value
        self.setConfig(updated)

    def _publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False) -> None:
        if not self._connected:
            return
        self._mqttClient.publish(topic, payload, qos=qos, retain=retain)

    def _publish_result(self, call_id: str, client_id: str, payload: bytes) -> None:
        topic = RESULT_PUBLISH_TOPIC.format(
            service=self._serviceName,
            call_id=call_id,
            client_id=client_id,
        )
        self._publish(topic, payload, qos=0, retain=False)
        logger.debug("Result sent to %s", topic)

    def _publish_error(self, call_id: str, client_id: str, payload: bytes) -> None:
        topic = ERROR_PUBLISH_TOPIC.format(
            service=self._serviceName,
            call_id=call_id,
            client_id=client_id,
        )
        self._publish(topic, payload, qos=0, retain=False)
        logger.debug("Error sent to %s", topic)

    def _publish_notification(self, method_name: str, payload: bytes) -> None:
        topic = NOTIFICATIONS_PUBLISH_TOPIC.format(
            service=self._serviceName,
            method=method_name,
        )
        self._publish(topic, payload, qos=0, retain=False)
        if method_name != "heartbeat":
            logger.debug("Notification sent to %s", topic)

    # --- Properties / Getters & Setters ---

    def brokerip(self) -> str:
        return self._brokerip

    def port(self) -> int:
        return self._port

    def serviceType(self) -> str:
        return self._type

    def type(self) -> str:
        return self._type

    def setType(self, service_type: str) -> None:
        self._type = service_type

    def serviceName(self) -> str:
        return self._serviceName

    def isRunning(self) -> bool:
        return self._connected

    def config(self) -> Dict[str, Any]:
        with self._procedure_lock:
            return dict(self._config)

    def setConfig(self, config: Dict[str, Any]) -> None:
        cleaned = dict(config) if isinstance(config, dict) else {}
        with self._procedure_lock:
            if self._config == cleaned:
                return
            self._config = cleaned
        if self.on_config_changed is not None:
            self._safe_invoke(self.on_config_changed, dict(cleaned))

    # --- Registration & Subscriptions ---

    def registerMethod(
        self, methodName: str, callback: Callable[[Any], Any], signature: str = ""
    ) -> None:
        with self._procedure_lock:
            self._procedureMap[methodName] = callback
            self._signatureMap[methodName] = signature

    def registerBinaryMethod(
        self, methodName: str, callback: Callable[[bytes], PayloadInput], signature: str = ""
    ) -> None:
        with self._procedure_lock:
            self._binaryProcedureMap[methodName] = callback
            self._signatureMap[methodName] = signature

    def unregister(self, methodName: str) -> None:
        with self._procedure_lock:
            self._procedureMap.pop(methodName, None)
            self._binaryProcedureMap.pop(methodName, None)
            self._signatureMap.pop(methodName, None)

    def subscribe(self, topic: str, qos: int = 0) -> None:
        with self._procedure_lock:
            self._customSubscriptions[topic] = int(qos)
        if self._connected:
            self._mqttClient.subscribe(topic, qos=int(qos))

    def addServiceTopic(self, topic: str, qos: int = 0, retain: bool = False) -> None:
        del retain
        self.subscribe(topic, qos=qos)

    # --- Built-in RPC Methods (matching C++ Microservice) ---

    def getConfig(self, params: Any = None) -> Dict[str, Any]:
        del params
        return self.config()

    def listMethods(self, params: Any = None) -> List[str]:
        filter_str = params if isinstance(params, str) else ""
        with self._procedure_lock:
            json_keys = sorted(self._procedureMap.keys())
            bin_keys = sorted(self._binaryProcedureMap.keys())

        if filter_str == "binary":
            return bin_keys
        if filter_str in ("json", "text"):
            return json_keys

        combined = list(json_keys)
        for key in bin_keys:
            if key not in combined:
                combined.append(key)
        return combined

    def getSignature(self, params: Any = None) -> str:
        if not isinstance(params, str):
            return ""
        with self._procedure_lock:
            return self._signatureMap.get(params, "")

    def ping(self, params: Any = None) -> Any:
        return params

    def requestRandomBytes(self, params: Any = None) -> str:
        max_bytes = 1 * 1024 * 1024
        try:
            count = int(params)
        except (TypeError, ValueError):
            count = 0
        clamped = max(0, min(count, max_bytes))
        return "x" * clamped

    def requestRandomBinBytes(self, params: bytes) -> bytes:
        max_bytes = 4 * 1024 * 1024
        try:
            count = int(params.decode("ascii", errors="ignore").strip())
        except ValueError:
            count = 0
        clamped = max(0, min(count, max_bytes))
        return b"x" * clamped

    # --- Heartbeat & Notifications ---

    def _build_heartbeat_document(self) -> Dict[str, Any]:
        return {
            "rpcMethods": self.listMethods("json"),
            "rpcMethods_binary": self.listMethods("binary"),
            "type": self.serviceType(),
            "config": self.config(),
        }

    def sendHeartbeat(self) -> None:
        self.sendNotification("heartbeat", self._build_heartbeat_document())

    def sendNotification(self, methodName: str, params: Any = None) -> None:
        self._publish_notification(methodName, json_to_payload(params))

    def sendBinaryNotification(self, methodName: str, payload: PayloadInput) -> None:
        self._publish_notification(methodName, _to_bytes(payload))

    # --- Lifecycle ---

    def start(self) -> None:
        if not self._brokerip:
            raise ValueError("No MQTT broker host configured!")
        if self._started:
            return

        logger.info(
            "Starting microservice %s on broker %s:%s...",
            self._serviceName,
            self._brokerip,
            self._port,
        )
        self._started = True
        self._connect_rc = None
        self._connected_event.clear()
        self._mqttClient.connect(self._brokerip, self._port)
        self._mqttClient.loop_start()

    def stop(self) -> None:
        logger.info("Shutting down microservice %s...", self._serviceName)
        self._started = False
        self._stop_heartbeat_thread()

        if self._connected:
            self.sendNotification("offline", True)
            self._mqttClient.disconnect()
            self._disconnected_event.wait(timeout=min(2.0, self._connect_timeout))
        self._mqttClient.loop_stop()
