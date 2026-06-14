from __future__ import annotations

import argparse
import socket
import sys
import threading
from typing import TextIO

from .common import (
    DEFAULT_TOPIC,
    PUBLISHER,
    ProtocolError,
    SUBSCRIBER,
    TERMINATE,
    decode_message,
    encode_message,
    normalize_role,
    normalize_topic,
    send_json,
)


class PubSubClient:
    def __init__(self, server_host: str, server_port: int, role: str, topic: str) -> None:
        self.server_host = server_host
        self.server_port = server_port
        self.role = normalize_role(role)
        self.topic = normalize_topic(topic)
        self._shutdown = threading.Event()
        self._socket: socket.socket | None = None
        self._reader: TextIO | None = None
        self._writer: TextIO | None = None

    def run(self) -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.connect((self.server_host, self.server_port))
            self._socket = sock
            self._reader = sock.makefile("r", encoding="utf-8", newline="\n")
            self._writer = sock.makefile("w", encoding="utf-8", newline="\n")

            send_json(
                self._writer,
                {"type": "hello", "role": self.role, "topic": self.topic},
            )

            welcome = self._reader.readline()
            if welcome:
                try:
                    welcome_payload = decode_message(welcome)
                    print(f"[client] {welcome_payload.get('message', 'connected')}")
                except ProtocolError:
                    print("[client] connected")

            receiver = threading.Thread(target=self._receive_loop, daemon=True)
            receiver.start()

            try:
                self._input_loop()
            except KeyboardInterrupt:
                self._shutdown.set()
            finally:
                self._shutdown.set()
                self._close_socket()
                receiver.join(timeout=1.0)

        return 0

    def _input_loop(self) -> None:
        assert self._writer is not None
        prompt = "[client] enter text (terminate to exit)> "
        while not self._shutdown.is_set():
            try:
                line = input(prompt)
            except EOFError:
                self._shutdown.set()
                break

            text = line.rstrip("\n")
            if text.strip().lower() == TERMINATE:
                send_json(self._writer, {"type": "message", "text": TERMINATE})
                self._shutdown.set()
                break

            if self.role == SUBSCRIBER:
                print("[client] subscriber mode does not publish messages; type terminate to exit")
                continue

            send_json(
                self._writer,
                {
                    "type": "message",
                    "text": text,
                    "role": self.role,
                    "topic": self.topic,
                },
            )
            print(f"[client] sent: {text}")

    def _receive_loop(self) -> None:
        assert self._reader is not None
        while not self._shutdown.is_set():
            try:
                raw_line = self._reader.readline()
            except OSError:
                break

            if not raw_line:
                break

            try:
                payload = decode_message(raw_line)
            except ProtocolError:
                continue

            message_type = payload.get("type")
            if message_type == "relay":
                topic = payload.get("topic", DEFAULT_TOPIC)
                text = payload.get("text", "")
                origin = payload.get("from_address", "unknown")
                print(f"[client] topic={topic} from={origin}: {text}")
            elif message_type == "welcome":
                continue

    def _close_socket(self) -> None:
        if self._writer is not None:
            try:
                self._writer.close()
            except OSError:
                pass
        if self._reader is not None:
            try:
                self._reader.close()
            except OSError:
                pass
        if self._socket is not None:
            try:
                self._socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self._socket.close()
            except OSError:
                pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the pub/sub client")
    parser.add_argument("server_ip", help="Server IP address")
    parser.add_argument("server_port", type=int, help="Server port")
    parser.add_argument("role", choices=[PUBLISHER, SUBSCRIBER], help="Publisher or subscriber mode")
    parser.add_argument("topic", nargs="?", default=DEFAULT_TOPIC, help="Topic or subject name")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    client = PubSubClient(args.server_ip, args.server_port, args.role, args.topic)
    try:
        return client.run()
    except ConnectionRefusedError:
        print("[client] could not connect to server")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
