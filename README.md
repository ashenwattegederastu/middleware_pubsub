# Middleware Pub/Sub

CLI TCP client-server application for the UCSC Middleware Architectures assignment.

## Features

- Task 1: single client/server text exchange
- Task 2: multiple concurrent clients with publisher and subscriber roles
- Task 3: topic-based routing for publishers and subscribers

## Project layout

- `my_server_app` starts the server and accepts the listening port as the only required argument.
- `my_client_app` starts a client and accepts `server_ip`, `server_port`, `role`, and optional `topic`.

## Examples

Start the server:

```bash
my_server_app 5000
```

Start a publisher:

```bash
my_client_app 192.168.10.2 5000 PUBLISHER TOPIC_A
```

Start a subscriber:

```bash
my_client_app 192.168.10.2 5000 SUBSCRIBER TOPIC_A
```

Type `terminate` in the client to disconnect and exit.

## Notes

- Publisher messages are displayed on the server terminal and relayed only to subscribers on the same topic.
- Subscribers receive messages from the server and do not echo publisher traffic back to publishers.
