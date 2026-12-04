# -*- coding: utf-8 -*-
"""Shared wire-protocol constants and helpers compatible with the C++ Microservice implementation."""

from __future__ import annotations

from enum import IntEnum
import json
import os
import re
from typing import Any, Optional, Union
import uuid

import paho.mqtt.client as mqtt


class ErrorCode(IntEnum):
    """Standardized RPC error codes matching C++ Microservice::ErrorCode."""

    INVALID_REQUEST = -32600
    UNKNOWN_PROCEDURE = -32601
    TIMEOUT = -32602
    INTERNAL_ERROR = -32603


CALL_SUBSCRIBE_TOPIC = "microservice/{service}/call/#"
CALL_PUBLISH_TOPIC = "microservice/{service}/call/{method}/{client_id}/{call_id}"
RESULT_SUBSCRIBE_TOPIC = "microservice/{service}/result/#"
RESULT_PUBLISH_TOPIC = "microservice/{service}/result/{call_id}/{client_id}"
ERROR_SUBSCRIBE_TOPIC = "microservice/{service}/error/#"
ERROR_PUBLISH_TOPIC = "microservice/{service}/error/{call_id}/{client_id}"
NOTIFY_SUBSCRIBE_TOPIC = "microservice/{service}/notify/#"
NOTIFY_PUBLISH_TOPIC = "microservice/{service}/notify/{method}/{client_id}"
NOTIFICATIONS_SUBSCRIBE_TOPIC = "microservice/{service}/notification/#"
NOTIFICATIONS_PUBLISH_TOPIC = "microservice/{service}/notification/{method}"
CONFIG_SUBSCRIBE_TOPIC = "microservice/{service}/config/#"
CONFIG_PUBLISH_TOPIC = "microservice/{service}/config/{key}"

REGEXP_CALL = re.compile(r"^microservice/([^/]+)/call/([^/]+)/([^/]+)/([^/]+)$")
REGEXP_RESULT = re.compile(r"^microservice/([^/]+)/result/([^/]+)/([^/]+)$")
REGEXP_ERROR = re.compile(r"^microservice/([^/]+)/error/([^/]+)/([^/]+)$")
REGEXP_NOTIFY = re.compile(r"^microservice/([^/]+)/notify/([^/]+)/([^/]+)$")
REGEXP_NOTIFICATION = re.compile(r"^microservice/([^/]+)/notification/([^/]+)$")
REGEXP_CONFIG = re.compile(r"^microservice/([^/]+)/config/(.+)$")

PayloadInput = Union[bytes, bytearray, memoryview, str]


def create_uuid() -> str:
    """Create a hyphenated UUID string without braces (matching Qt QUuid::WithoutBraces)."""
    return str(uuid.uuid4())


def _to_bytes(payload: PayloadInput) -> bytes:
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, (bytearray, memoryview)):
        return bytes(payload)
    if isinstance(payload, str):
        return payload.encode("utf-8")
    raise TypeError(f"Unsupported payload type: {type(payload)!r}")


def _reject_invalid_constant(value: str) -> Any:
    raise ValueError(f"Non-standard JSON constant not allowed: {value}")


def is_payload_json(payload: PayloadInput) -> bool:
    """Return True if payload is a 1-element JSON array, matching C++ Microservice::isPayloadJson."""
    raw = _to_bytes(payload)
    if not raw.startswith(b"["):
        return False

    try:
        doc = json.loads(raw.decode("utf-8"), parse_constant=_reject_invalid_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return False

    return isinstance(doc, list) and len(doc) == 1


def payload_to_json(payload: PayloadInput) -> Any:
    """Unwrap a 1-element JSON array payload, matching C++ Microservice::payloadToJson."""
    raw = _to_bytes(payload)
    try:
        doc = json.loads(raw.decode("utf-8"), parse_constant=_reject_invalid_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return None

    if not isinstance(doc, list) or not doc:
        return None
    return doc[0]


def json_to_payload(value: Any) -> bytes:
    """Wrap any JSON-serializable value into a compact 1-element JSON array, matching C++ Microservice::jsonToPayload."""
    return json.dumps(
        [value],
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def resolve_broker_host(broker: Optional[str] = None, default: str = "localhost") -> str:
    if broker is not None and broker != "":
        return broker
    env_broker = os.environ.get("BROKER_IP", "")
    return env_broker if env_broker else default


def resolve_broker_port(port: Optional[int] = None, default: int = 1883) -> int:
    if port is not None:
        return int(port)
    env_port = os.environ.get("BROKER_PORT", "").strip()
    return int(env_port) if env_port else default


def extract_rc(reason_code: Any) -> int:
    """Normalize a Paho v1 int rc or v2 ReasonCode into an integer return code (0 = success)."""
    if isinstance(reason_code, int):
        return reason_code
    if hasattr(reason_code, "value"):
        return int(reason_code.value)
    return 0 if reason_code == 0 else 1


def create_mqtt_client(
    client_id: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
) -> mqtt.Client:
    """Create a Paho MQTT v3.1.1 client compatible with both paho-mqtt 1.x and 2.x."""
    safe_client_id = client_id.replace("+", "wildcard").replace("#", "all")
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=safe_client_id,
            clean_session=True,
            protocol=mqtt.MQTTv311,
        )
    else:
        client = mqtt.Client(
            client_id=safe_client_id,
            clean_session=True,
            protocol=mqtt.MQTTv311,
        )

    resolved_user = username if username is not None else (os.environ.get("BROKER_USERNAME") or "None")
    resolved_pass = password if password is not None else (os.environ.get("BROKER_PASSWORD") or "None")
    client.username_pw_set(resolved_user, resolved_pass)
    return client
