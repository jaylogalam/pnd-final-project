"""Receiver. Shows the filtered messages the server forwards from the client, and
can reply: replies go through the server (filtered too) back to the client.

Run:  python receiver.py [--name NAME] [--host H] [--port P]
"""
import _thread
import argparse
import json
import readline
import socket
import sys
import threading

ROLE = "receiver"
PROMPT = "You: "


last_sent = ""  # libedit keeps returning the submitted line until the next key is typed


def show(line):
    """Print above the prompt without losing what is being typed."""
    typed = readline.get_line_buffer()
    if typed.strip() == last_sent:
        typed = ""
    sys.stdout.write(f"\r\033[K{line}\n{PROMPT}{typed}")
    sys.stdout.flush()


def listen(sock):
    for raw in sock.makefile("r", encoding="utf-8"):
        msg = json.loads(raw)
        show(f"{msg['name']}: {msg['text']}" if msg["type"] == "chat" else f"[server] {msg['text']}")
    show("[server] connection closed")
    _thread.interrupt_main()


def parse_args():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--name", default=ROLE.capitalize(), help="name the other side sees")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=5000)
    return p.parse_args()


def connect(host, port):
    try:
        return socket.create_connection((host, port))
    except OSError as e:
        sys.exit(f"cannot reach the server at {host}:{port} ({e}); start server.py first")


def send(sock, obj):
    sock.sendall((json.dumps(obj) + "\n").encode())


def chat_loop(sock):
    """Read lines from the user and send each non-empty one."""
    global last_sent
    while True:
        text = input(PROMPT).strip()
        last_sent = text
        if text:
            send(sock, {"text": text})


def main():
    args = parse_args()
    sock = connect(args.host, args.port)
    send(sock, {"role": ROLE, "name": args.name})
    threading.Thread(target=listen, args=(sock,), daemon=True).start()
    print(f"Connected to {args.host}:{args.port} as {args.name}. "
          "Type a message and press Enter; Ctrl+C to quit.")
    try:
        chat_loop(sock)
    except (KeyboardInterrupt, EOFError, OSError):
        print()
    finally:
        sock.close()


if __name__ == "__main__":
    main()
