"""Quiz host.  python3 host.py [PORT] [QUESTIONS.json]

Keys: n = next question, q = quit.
A questions file is a list of {"q": text, "choices": [up to 4], "answer": "A"}.
"""

import json
import select
import sys
import termios
import time
import tty

from transport import Transport

LIMIT = 20.0            # seconds to answer
MAX_MESSAGE = 1024
LETTERS = "ABCD"

QUESTIONS = [
    {"q": "Which layer does UDP belong to?",
     "choices": ["Link", "Network", "Transport", "Application"], "answer": "C"},
    {"q": "Stop-and-wait allows how many unacknowledged packets?",
     "choices": ["0", "1", "8", "Unlimited"], "answer": "B"},
    {"q": "What does RTT stand for?",
     "choices": ["Round-trip time", "Real transfer time",
                 "Retry timeout", "Routing table"], "answer": "A"},
]


class Player:
    def __init__(self, name):
        self.name = name
        self.peer = None            # None while disconnected
        self.raw_score = 0
        self.adj_score = 0
        self.asked = None           # (question number, time first sent)
        self.resent_before = 0
        self.answer = None          # dict for the current question


class Game:
    def __init__(self, transport, questions):
        self.t = transport
        self.questions = questions
        self.players = {}           # name -> Player; kept after disconnects
        self.number = -1            # current question
        self.open = False
        self.deadline = 0.0
        self.results = []           # lines describing the last question

    def send(self, peer, message):
        data = json.dumps(message, separators=(",", ":")).encode()
        try:
            self.t.send(peer, data)
        except ConnectionError:
            pass                    # noticed by check_disconnects

    def by_peer(self, peer):
        return next((p for p in self.players.values() if p.peer == peer), None)

    def ask(self, player):
        item = self.questions[self.number]
        # A player who rejoins keeps the original start time.
        if player.asked is None or player.asked[0] != self.number:
            player.asked = (self.number, time.monotonic())
        player.resent_before = self.t.stats(player.peer)["resent"]
        self.send(player.peer, {
            "t": "q", "n": self.number, "total": len(self.questions),
            "q": item["q"], "c": item["choices"],
            "left": round(self.deadline - time.monotonic(), 1),
            "done": player.answer is not None})

    def next_question(self):
        if self.open or self.number + 1 >= len(self.questions):
            return
        if not any(p.peer for p in self.players.values()):
            return
        self.number += 1
        self.open = True
        self.results = []
        self.deadline = time.monotonic() + LIMIT
        for player in self.players.values():
            player.answer = None
            if player.peer:
                self.ask(player)

    def handle(self, peer, data, arrived):
        try:
            message = json.loads(data)
            kind = message["t"]
            if kind == "join":
                self.join(peer, str(message["name"]))
                return
            player = self.by_peer(peer)
            if player is None or message["n"] != self.number:
                return
            if kind == "answer":
                self.take_answer(player, str(message["a"]), arrived)
            elif kind == "resent" and player.answer:
                player.answer["resent"] = True
                if not self.open:
                    self.build_results()
        except (ValueError, KeyError, TypeError):
            pass                    # ignore malformed messages

    def join(self, peer, name):
        name = "".join(c for c in name if c.isprintable())[:12] or "anon"
        player = self.players.setdefault(name, Player(name))
        old = self.by_peer(peer)
        if old:
            old.peer = None
        player.peer = peer          # the newest connection takes the name
        if self.open:
            self.ask(player)
        else:
            self.send(peer, {"t": "board", "text": self.board_text()})

    def take_answer(self, player, letter, arrived):
        if (not self.open or player.answer or player.asked is None
                or player.asked[0] != self.number
                or letter not in LETTERS[:len(self.questions[self.number]["choices"])]):
            return
        stats = self.t.stats(player.peer)
        raw = arrived - player.asked[1]
        # question out + answer back = one round trip spent on the path
        adjusted = max(0.0, raw - (stats["rtt_ms"] or 0.0) / 1000)
        player.answer = {
            "letter": letter, "raw": raw, "adj": adjusted,
            "correct": letter == self.questions[self.number]["answer"],
            "resent": stats["resent"] > player.resent_before}

    def finish_question(self):
        self.open = False
        for player in self.players.values():
            a = player.answer
            if a and a["correct"]:
                # 1000 for being right, up to 500 more for being quick
                player.raw_score += 1000 + round(500 * max(0, 1 - a["raw"] / LIMIT))
                player.adj_score += 1000 + round(500 * max(0, 1 - a["adj"] / LIMIT))
        self.build_results()
        for player in self.players.values():
            if player.peer:
                self.send(player.peer, {"t": "board", "text": self.board_text()})

    def build_results(self):
        right = [p for p in self.players.values()
                 if p.answer and p.answer["correct"]]
        by_raw = sorted(right, key=lambda p: p.answer["raw"])
        by_adj = sorted(right, key=lambda p: p.answer["adj"])
        item = self.questions[self.number]
        self.results = [f"Q{self.number + 1} answer: {item['answer']}",
                        f"{'Fastest correct: RAW':<28}ADJUSTED (minus RTT)"]
        for i, (r, a) in enumerate(zip(by_raw[:5], by_adj[:5]), 1):
            left = (f"{i}. {r.name:<12} {r.answer['raw']:6.3f}s"
                    f"{'*' if r.answer['resent'] else ''}")
            self.results.append(
                f"{left:<28}{i}. {a.name:<12} {a.answer['adj']:6.3f}s"
                f"{'*' if a.answer['resent'] else ''}")
        if not right:
            self.results.append("nobody got it right")
        elif any(p.answer["resent"] for p in right):
            self.results.append("* a retransmission may have inflated this time")

    def standings(self):
        players = list(self.players.values())
        by_raw = sorted(players, key=lambda p: -p.raw_score)
        by_adj = sorted(players, key=lambda p: -p.adj_score)
        lines = [f"{'TOTAL: RAW':<28}ADJUSTED"]
        for i, (r, a) in enumerate(zip(by_raw[:8], by_adj[:8]), 1):
            left = f"{i}. {r.name:<12} {r.raw_score:5}{'' if r.peer else ' (off)'}"
            lines.append(f"{left:<28}{i}. {a.name:<12} {a.adj_score:5}"
                         f"{'' if a.peer else ' (off)'}")
        return lines

    def board_text(self):
        lines = self.results + [""] + self.standings()
        # keep the message inside the transport's size limit
        while len(json.dumps({"t": "board", "text": "\n".join(lines)})) > MAX_MESSAGE:
            lines.pop()
        return "\n".join(lines)

    def check_disconnects(self):
        connected = set(self.t.peers())
        for player in self.players.values():
            if player.peer and player.peer not in connected:
                player.peer = None

    def tick(self):
        self.check_disconnects()
        if self.open:
            online = [p for p in self.players.values() if p.peer]
            everyone = online and all(p.answer for p in online)
            if everyone or time.monotonic() >= self.deadline:
                self.finish_question()

    def screen(self, port):
        lines = [f"QUIZ HOST  udp/{port}   n = next question, q = quit", ""]
        if self.number < 0:
            lines.append("Waiting for players. Press n to start.")
        else:
            item = self.questions[self.number]
            lines.append(f"Question {self.number + 1}/{len(self.questions)}: {item['q']}")
            lines += [f"  {LETTERS[i]}) {c}" for i, c in enumerate(item["choices"])]
            if self.open:
                answered = sum(1 for p in self.players.values() if p.answer)
                lines.append(f"{max(0, self.deadline - time.monotonic()):.0f}s left, "
                             f"{answered} answered")
            else:
                lines += [""] + self.results
                if self.number + 1 == len(self.questions):
                    lines.append("Quiz over.")
        lines += [""] + self.standings() + ["", "STATUS"]
        for peer in self.t.peers():
            s = self.t.stats(peer)
            player = self.by_peer(peer)
            rtt = "-" if s["rtt_ms"] is None else f"{s['rtt_ms']:.1f}"
            lines.append(f"  {player.name if player else peer[0]:<15} rtt_ms={rtt:<8} "
                         f"resent={s['resent']:<5} dropped={s['dropped']}")
        return lines


def draw(lines):
    # home, rewrite each line, clear whatever is left over
    sys.stdout.write("\x1b[H" + "".join(f"{line}\x1b[K\n" for line in lines) + "\x1b[J")
    sys.stdout.flush()


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
    questions = QUESTIONS
    if len(sys.argv) > 2:
        with open(sys.argv[2]) as f:
            questions = json.load(f)
    for item in questions:
        # fail at startup, not in the middle of a game
        assert 2 <= len(item["choices"]) <= 4, f"need 2-4 choices: {item['q']}"
        assert item["answer"] in LETTERS[:len(item["choices"])], item["q"]
        assert len(json.dumps(item)) < MAX_MESSAGE - 100, f"too long: {item['q']}"

    transport = Transport()
    transport.bind(port)
    game = Game(transport, questions)
    saved = termios.tcgetattr(sys.stdin)
    shown = None
    try:
        tty.setcbreak(sys.stdin.fileno())
        sys.stdout.write("\x1b[?1049h\x1b[?25l\x1b[2J")
        while True:
            if select.select([sys.stdin], [], [], 0)[0]:
                key = sys.stdin.read(1).lower()
                if key == "q":
                    break
                if key == "n":
                    game.next_question()
            item = transport.recv(timeout=0.05)
            if item:
                game.handle(item[0], item[1], time.monotonic())
            game.tick()
            lines = game.screen(port)
            if lines != shown:
                draw(lines)
                shown = lines
    except KeyboardInterrupt:
        pass
    finally:
        termios.tcsetattr(sys.stdin, termios.TCSADRAIN, saved)
        sys.stdout.write("\x1b[?25h\x1b[?1049l")
        sys.stdout.flush()
        transport.close()


if __name__ == "__main__":
    main()