from __future__ import annotations

import argparse
import socket
import threading
from dataclasses import dataclass, field
from typing import TextIO

from .common import (
    ClientHello,
    ClientMessage,
    DEFAULT_TOPIC,
    PUBLISHER,
    ProtocolError,
    SUBSCRIBER,
    TERMINATE,
    ServerRelay,
    decode_message,
    normalize_role,
    normalize_topic,
    send_json,
)


@dataclass
class ClientConnection:
    sock: socket.socket
    reader: TextIO
    writer: TextIO
    address: str
    role: str = ""
    topic: str = DEFAULT_TOPIC
    alive: bool = True

    def close(self) -> None:
        self.alive = False
        try:
            self.reader.close()
        except OSError:
            pass
        try:
            self.writer.close()
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


@dataclass
class ConnectionRegistry:
    lock: threading.Lock = field(default_factory=threading.Lock)
    clients: list[ClientConnection] = field(default_factory=list)

    def add(self, client: ClientConnection) -> None:
        with self.lock:
            self.clients.append(client)

    def remove(self, client: ClientConnection) -> None:
        with self.lock:
            if client in self.clients:
                self.clients.remove(client)

    def subscribers_for_topic(self, topic: str) -> list[ClientConnection]:
        with self.lock:
            return [
                client
                for client in self.clients
                if client.alive and client.role == SUBSCRIBER and client.topic == topic
            ]


class PubSubServer:
    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port = port
        self.registry = ConnectionRegistry()
        self._shutdown = threading.Event()

    def serve_forever(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
            server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server_socket.bind((self.host, self.port))
            server_socket.listen()
            print(f"[server] listening on {self.host}:{self.port}")

            while not self._shutdown.is_set():
                try:
                    server_socket.settimeout(1.0)
                    client_sock, address = server_socket.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break

                thread = threading.Thread(
                    target=self._handle_client,
                    args=(client_sock, address),
                    daemon=True,
                )
                thread.start()

    def _handle_client(self, client_sock: socket.socket, address: tuple[str, int]) -> None:
        peer = f"{address[0]}:{address[1]}"
        try:
            reader = client_sock.makefile("r", encoding="utf-8", newline="\n")
            writer = client_sock.makefile("w", encoding="utf-8", newline="\n")
            client = ClientConnection(sock=client_sock, reader=reader, writer=writer, address=peer)

            hello_line = reader.readline()
            if not hello_line:
                raise ProtocolError("Missing hello message")
            hello_payload = decode_message(hello_line)
            if hello_payload.get("type") != "hello":
                raise ProtocolError("First payload must be a hello message")

            role = normalize_role(str(hello_payload.get("role", "")))
            topic = normalize_topic(hello_payload.get("topic"))
            client.role = role
            client.topic = topic
            self.registry.add(client)
            print(f"[server] connected {peer} role={role} topic={topic}")

            send_json(
                writer,
                {
                    "type": "welcome",
                    "role": role,
                    "topic": topic,
                    "message": f"Connected as {role} on topic {topic}",
                },
            )

            while client.alive:
                raw_line = reader.readline()
                if not raw_line:
                    break

                payload = decode_message(raw_line)
                message_type = payload.get("type")
                if message_type != "message":
                    continue

                text = str(payload.get("text", ""))
                client_message = ClientMessage(text=text, topic=topic, role=role)
                print(f"[server] {peer} [{client_message.role}/{client_message.topic}] {client_message.text}")

                if text.strip().lower() == TERMINATE:
                    break

                if role == PUBLISHER:
                    self._broadcast_to_subscribers(client_message, peer)
        except (OSError, ProtocolError, ValueError) as exc:
            print(f"[server] disconnecting {peer}: {exc}")
        finally:
            self.registry.remove(client) if "client" in locals() else None
            if "client" in locals():
                client.close()
            else:
                try:
                    client_sock.close()
                except OSError:
                    pass
            print(f"[server] closed {peer}")

    def _broadcast_to_subscribers(self, client_message: ClientMessage, peer: str) -> None:
        subscribers = self.registry.subscribers_for_topic(client_message.topic)
        relay = ServerRelay(
            topic=client_message.topic,
            text=client_message.text,
            from_role=client_message.role,
            from_address=peer,
        )

        for subscriber in subscribers:
            try:
                send_json(
                    subscriber.writer,
                    {
                        "type": "relay",
                        "topic": relay.topic,
                        "text": relay.text,
                        "from_role": relay.from_role,
                        "from_address": relay.from_address,
                    },
                )
            except OSError:
                subscriber.alive = False
                self.registry.remove(subscriber)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the pub/sub server")
    parser.add_argument("port", type=int, help="Port to listen on")
    parser.add_argument("--host", default="0.0.0.0", help="Host to bind to")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    server = PubSubServer(args.host, args.port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("[server] shutting down")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
