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


def main():
    global last_sent
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--name", default="Receiver", help="name the other side sees")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=5000)
    args = p.parse_args()

    try:
        sock = socket.create_connection((args.host, args.port))
    except OSError as e:
        sys.exit(f"cannot reach the server at {args.host}:{args.port} ({e}); start server.py first")

    def send(obj):
        sock.sendall((json.dumps(obj) + "\n").encode())

    send({"role": ROLE, "name": args.name})
    threading.Thread(target=listen, args=(sock,), daemon=True).start()
    print(f"Connected to {args.host}:{args.port} as {args.name}. "
          "Type a message and press Enter; Ctrl+C to quit.")
    try:
        while True:
            text = input(PROMPT).strip()
            last_sent = text
            if text:
                send({"text": text})
    except (KeyboardInterrupt, EOFError, OSError):
        print()
    finally:
        sock.close()


if __name__ == "__main__":
    main()
