#!/usr/bin/env python3
"""Subscribes to a public channel on a Reverb server and prints what arrives (standard library only).

    scripts/subscribe.py 127.0.0.1:8081 my-channel [seconds]

Reads REVERB_APP_KEY like the server does. Prints one JSON message per line, and exits after
`seconds` (default 10) or on Ctrl+C.
"""
import base64, os, socket, struct, sys, time

host, port = sys.argv[1].rsplit(":", 1)
channel = sys.argv[2]
seconds = float(sys.argv[3]) if len(sys.argv) > 3 else 10
key = os.environ.get("REVERB_APP_KEY", "local-key")


def send(sock, text):
    payload = text.encode()
    mask = os.urandom(4)
    header = bytes([0x81])
    if len(payload) < 126:
        header += bytes([0x80 | len(payload)])
    else:
        header += bytes([0x80 | 126]) + struct.pack(">H", len(payload))
    sock.sendall(header + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))


def read(sock, count):
    data = b""
    while len(data) < count:
        chunk = sock.recv(count - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data


def receive(sock):
    """One text message, or None for a control frame."""
    first, second = read(sock, 2)
    length = second & 0x7F
    if length == 126:
        (length,) = struct.unpack(">H", read(sock, 2))
    elif length == 127:
        (length,) = struct.unpack(">Q", read(sock, 8))
    payload = read(sock, length)
    return payload.decode() if first & 0x0F == 1 else None


sock = socket.create_connection((host, int(port)))
sock.sendall(
    (
        f"GET /app/{key}?protocol=7&client=py&version=1 HTTP/1.1\r\nHost: {host}:{port}\r\n"
        "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
        f"Sec-WebSocket-Key: {base64.b64encode(os.urandom(16)).decode()}\r\n\r\n"
    ).encode()
)
head = b""
while not head.endswith(b"\r\n\r\n"):
    head += sock.recv(1)
assert b" 101 " in head.split(b"\r\n")[0], head
deadline = time.time() + seconds
subscribed = False
try:
    while time.time() < deadline:
        sock.settimeout(max(deadline - time.time(), 0.1))
        try:
            message = receive(sock)
        except (socket.timeout, EOFError):
            break
        if message is None:
            continue
        print(message, flush=True)
        if not subscribed and "connection_established" in message:
            send(sock, '{"event":"pusher:subscribe","data":{"channel":"%s"}}' % channel)
            subscribed = True
except KeyboardInterrupt:
    pass
