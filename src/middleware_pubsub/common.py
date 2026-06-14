from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, TextIO

DEFAULT_TOPIC = "GENERAL"
PUBLISHER = "PUBLISHER"
SUBSCRIBER = "SUBSCRIBER"
TERMINATE = "terminate"


@dataclass(frozen=True)
class ClientHello:
    role: str
    topic: str


@dataclass(frozen=True)
class ClientMessage:
    text: str
    topic: str
    role: str


@dataclass(frozen=True)
class ServerRelay:
    topic: str
    text: str
    from_role: str
    from_address: str


class ProtocolError(ValueError):
    pass


def normalize_role(role: str) -> str:
    normalized = role.strip().upper()
    if normalized not in {PUBLISHER, SUBSCRIBER}:
        raise ProtocolError(f"Unsupported role: {role}")
    return normalized


def normalize_topic(topic: str | None) -> str:
    cleaned = (topic or DEFAULT_TOPIC).strip()
    return cleaned or DEFAULT_TOPIC


def encode_message(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=True, separators=(",", ":"))


def decode_message(raw_line: str) -> dict[str, Any]:
    try:
        payload = json.loads(raw_line)
    except json.JSONDecodeError as exc:
        raise ProtocolError("Invalid JSON payload") from exc

    if not isinstance(payload, dict):
        raise ProtocolError("Protocol payload must be a JSON object")
    return payload


def send_json(writer: TextIO, payload: dict[str, Any]) -> None:
    writer.write(encode_message(payload) + "\n")
    writer.flush()
