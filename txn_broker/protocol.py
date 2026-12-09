"""Length-prefixed JSON framing for the local loopback broker."""

import json
import socket
import struct
from typing import Any, Dict

MAX_FRAME_BYTES = 16 * 1024 * 1024


class ProtocolError(Exception):
    pass


def encode_frame(message: Dict[str, Any]) -> bytes:
    payload = json.dumps(
        message, ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")
    if len(payload) > MAX_FRAME_BYTES:
        raise ProtocolError("frame_too_large")
    return struct.pack(">I", len(payload)) + payload


def _recvn(sock: socket.socket, size: int) -> bytes:
    chunks = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("connection_closed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def send_message(sock: socket.socket, message: Dict[str, Any]) -> None:
    sock.sendall(encode_frame(message))


def read_message(sock: socket.socket) -> Dict[str, Any]:
    header = _recvn(sock, 4)
    (length,) = struct.unpack(">I", header)
    if length == 0 or length > MAX_FRAME_BYTES:
        raise ProtocolError("invalid_frame_length")
    payload = _recvn(sock, length)
    try:
        message = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("invalid_json_frame") from exc
    if not isinstance(message, dict):
        raise ProtocolError("invalid_message_object")
    return message
