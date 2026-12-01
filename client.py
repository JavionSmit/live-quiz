"""Quiz client.  python3 client.py HOST NAME [PORT]

Keys: a b c d = answer, q = quit. Rejoin with the same NAME to keep your score.
"""

import json
import select
import sys
import termios
import time
import tty

from transport import Transport

LETTERS = "ABCD"


def draw(lines):
    sys.stdout.write("\x1b[H" + "".join(f"{line}\x1b[K\n" for line in lines) + "\x1b[J")
    sys.stdout.flush()


def clean(text):
    """Strip control characters so network data cannot drive the terminal."""
    return "".join(c for c in str(text) if c.isprintable() or c == "\n")


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    host, name = sys.argv[1], sys.argv[2]
    port = int(sys.argv[3]) if len(sys.argv) > 3 else 5000

    transport = Transport()
    print(f"connecting to {host}:{port} ...")
    try:
        server = transport.connect(host, port)
    except (ConnectionError, OSError) as error:
        sys.exit(str(error))

    def send(message):
        try:
            transport.send(server, json.dumps(message).encode())
        except ConnectionError:
            pass

    send({"t": "join", "name": name[:12]})

    question = None         # current question message, or None
    board = "Waiting for the host to start."
    choice = None           # letter we answered with
    deadline = 0.0
    report_at = None        # when to check whether our answer was resent
    resent_before = 0
    answered_n = None
    shown = None

    saved = termios.tcgetattr(sys.stdin)
    try:
        tty.setcbreak(sys.stdin.fileno())
        sys.stdout.write("\x1b[?1049h\x1b[?25l\x1b[2J")
        while True:
            if select.select([sys.stdin], [], [], 0)[0]:
                key = sys.stdin.read(1).upper()
                if key == "Q":
                    break
                if (question and choice is None and time.monotonic() < deadline
                        and key in LETTERS[:len(question["c"])]):
                    choice = key
                    resent_before = transport.stats(server)["resent"]
                    answered_n = question["n"]
                    send({"t": "answer", "n": answered_n, "a": key})
                    report_at = time.monotonic() + 1.5

            item = transport.recv(timeout=0.05)
            if item:
                message = json.loads(item[1])
                if message["t"] == "q":
                    question = message
                    choice = "?" if message["done"] else None
                    deadline = time.monotonic() + message["left"]
                    report_at = None
                elif message["t"] == "board":
                    question = None
                    board = clean(message["text"])

            # Tell the host if our answer may have needed a retransmission.
            if report_at and time.monotonic() >= report_at:
                if transport.stats(server)["resent"] > resent_before:
                    send({"t": "resent", "n": answered_n})
                report_at = None

            connected = server in transport.peers()
            lines = [f"QUIZ  player: {clean(name)[:12]}   q = quit", ""]
            if question:
                lines.append(f"Question {question['n'] + 1}/{question['total']}: "
                             f"{clean(question['q'])}")
                lines += [f"  {LETTERS[i]}) {clean(c)}"
                          for i, c in enumerate(question["c"])]
                if choice == "?":
                    lines.append("You already answered this one.")
                elif choice:
                    lines.append(f"You answered {choice}. Waiting for the others.")
                else:
                    left = max(0, deadline - time.monotonic())
                    lines.append(f"Press a letter. {left:.0f}s left")
            else:
                lines += board.split("\n")

            s = transport.stats(server)
            rtt = "-" if s["rtt_ms"] is None else f"{s['rtt_ms']:.1f}"
            lines += ["", "STATUS",
                      f"  host  rtt_ms={rtt}  resent={s['resent']}  "
                      f"dropped={s['dropped']}"]
            if not connected:
                lines.append("  DISCONNECTED. Press q, then run again to rejoin.")
            if lines != shown:
                draw(lines)
                shown = lines
    except KeyboardInterrupt:
        pass
    finally:
        termios.tcsetattr(sys.stdin, termios.TCSADRAIN, saved)
        sys.stdout.write("\x1b[?25h\x1b[?1049l")
        sys.stdout.flush()
        transport.close(flush_timeout=2.0)


if __name__ == "__main__":
    main()