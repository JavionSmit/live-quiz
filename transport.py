# transport.py
# Stop-and-wait reliable transport over a single UDP socket.
#
# Each peer, identified by (ip, port), has its own sequence numbers, send queue
# and timers. At most one DATA packet per peer is unacknowledged at a time.
#
# There are no background threads. Packets are read, acknowledged and
# retransmitted only inside connect, send, receive/recv and close, so call
# recv often. Use a Transport from one thread only.
#
# For testing, two environment variables are read at construction (default 0):
#   TRANSPORT_LOSS   fraction (0 to 1) of outgoing datagrams to discard
#   TRANSPORT_DELAY  milliseconds to hold each outgoing datagram (one way)
# Held datagrams are released only inside calls to the transport.


import collections
import os
import random
import select
import socket
import struct
import time
import zlib

# magic, type, session, seq, length, checksum  (16 bytes, network byte order)
HEADER = struct.Struct("!BBIIHI")
MAGIC = 0x51
SYN, SYNACK, DATA, ACK, PING, PONG, FIN = range(1, 8)

MAX_DATA = 1024
TICK = 0.01              # timer resolution, seconds
INITIAL_RTO = 0.2
MIN_RTO, MAX_RTO = 0.05, 1.0
MAX_RETRIES = 12         # retransmissions before the peer is declared closed
PING_IDLE = 1.0          # probe a peer that has been quiet this long
PEER_TIMEOUT = 10.0      # close a peer that has been quiet this long


def _pack(kind, session, seq=0, data=b""):
    blank = HEADER.pack(MAGIC, kind, session, seq, len(data), 0)
    checksum = zlib.crc32(data, zlib.crc32(blank))
    return HEADER.pack(MAGIC, kind, session, seq, len(data), checksum) + data


def _unpack(packet):
    """Return (kind, session, seq, data), or None if the packet is invalid."""
    if len(packet) < HEADER.size:
        return None
    magic, kind, session, seq, length, checksum = HEADER.unpack_from(packet)
    data = packet[HEADER.size:]
    if magic != MAGIC or length != len(data):
        return None
    blank = HEADER.pack(magic, kind, session, seq, length, 0)
    if zlib.crc32(data, zlib.crc32(blank)) != checksum:
        return None
    return kind, session, seq, data


class _Peer:
    def __init__(self, session):
        self.session = session
        self.connected = False
        self.closed = False
        # sending side
        self.outbox = collections.deque()   # head is the message in flight
        self.send_seq = 0                   # sequence number of the head
        self.in_flight = False
        self.sent_at = 0.0
        self.retries = 0
        # receiving side
        self.recv_seq = 0                   # next sequence number expected
        # timing
        self.srtt = None
        self.rttvar = 0.0
        self.rto = INITIAL_RTO
        self.last_heard = self.last_ping = time.monotonic()
        # counters
        self.sent = self.received = self.resent = self.dropped = 0

    def add_rtt(self, sample):
        if self.srtt is None:
            self.srtt, self.rttvar = sample, sample / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - sample)
            self.srtt = 0.875 * self.srtt + 0.125 * sample
        self.rto = min(MAX_RTO, max(MIN_RTO, self.srtt + max(0.02, 4 * self.rttvar)))


class Transport:
    def __init__(self):
        self._loss = float(os.environ.get("TRANSPORT_LOSS", "0"))
        self._delay = float(os.environ.get("TRANSPORT_DELAY", "0")) / 1000
        self._delayed = collections.deque()  # (release time, datagram, address)
        self._sock = None
        self._peers = {}                    # (ip, port) -> _Peer
        self._inbox = collections.deque()
        self._hosting = False
        self._closed = False

    # ---------- the seven methods ----------

    def bind(self, port):
        """Host side. Start accepting peers on this UDP port."""
        self._open(("0.0.0.0", port))
        self._hosting = True

    def connect(self, host, port, timeout=5.0):
        """Client side. Return the host's peer, or raise ConnectionError."""
        addr = (socket.gethostbyname(host), port)
        self._open(("0.0.0.0", 0))
        session = random.getrandbits(32)
        state = self._peers[addr] = _Peer(session)

        deadline = time.monotonic() + timeout
        next_syn = 0.0
        while time.monotonic() < deadline:
            if time.monotonic() >= next_syn:
                self._raw_send(_pack(SYN, session), addr)
                next_syn = time.monotonic() + 0.2
            self._wait(TICK)
            self._service()
            if state.connected:
                return addr
        self.close()
        raise ConnectionError(f"no reply from {host}:{port} over UDP")

    def send(self, peer, data):
        """Queue up to 1024 bytes for reliable, in-order delivery."""
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("data must be bytes")
        if len(data) > MAX_DATA:
            raise ValueError(f"data is {len(data)} bytes; limit is {MAX_DATA}")
        state = self._peers.get(peer)
        if state is None or not state.connected:
            raise ConnectionError(f"not connected to {peer}")
        state.outbox.append(bytes(data))
        state.sent += 1
        if not state.in_flight:
            self._send_head(peer, state)
        self._service()

    def receive(self, timeout=None):
        """Return (peer, data), or None on timeout or once closed."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if not self._closed:
                self._service()
            if self._inbox:
                return self._inbox.popleft()
            if self._closed or self._sock is None:
                return None
            left = TICK if deadline is None else deadline - time.monotonic()
            if left <= 0:
                return None
            self._wait(min(left, TICK))

    recv = receive

    def peers(self):
        """Return the peers that are currently connected."""
        return [a for a, p in self._peers.items() if p.connected]

    def close(self, flush_timeout=5.0):
        """Try to deliver queued messages, tell peers, and shut down."""
        if self._closed:
            return
        if self._sock:
            deadline = time.monotonic() + flush_timeout
            while (any(p.outbox for p in self._peers.values())
                   and time.monotonic() < deadline):
                self._wait(TICK)
                self._service()
        for addr, state in self._peers.items():
            if state.connected:
                # FIN is not acknowledged, so send a few copies.
                for _ in range(3):
                    self._raw_send(_pack(FIN, state.session), addr)
                self._close_peer(state)
        while self._delayed:                # let held datagrams out first
            self._wait(TICK)
            self._release()
        self._closed = True
        if self._sock:
            self._sock.close()

    def stats(self, peer):
        """Counters for a peer; still available after it has closed."""
        p = self._peers[peer]
        return {
            "rtt_ms": None if p.srtt is None else round(p.srtt * 1000, 3),
            "sent": p.sent,             # messages accepted by send()
            "received": p.received,     # messages delivered, no duplicates
            "resent": p.resent,         # DATA retransmissions
            "dropped": p.dropped,       # messages never acknowledged
            "closed": p.closed,
        }

    # ---------- internals ----------

    def _open(self, address):
        if self._sock or self._closed:
            raise RuntimeError("use a new Transport for each bind/connect")
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.bind(address)
        except OSError:
            sock.close()
            raise
        sock.setblocking(False)
        self._sock = sock

    def _wait(self, seconds):
        """Block until a datagram arrives, a held one is due, or time is up."""
        if self._delayed:
            due = self._delayed[0][0] - time.monotonic()
            seconds = max(0.0, min(seconds, due))
        select.select([self._sock], [], [], seconds)

    def _service(self):
        """Handle waiting datagrams, then run any timers that are due."""
        for _ in range(100):                # bounded so we cannot be starved
            try:
                packet, addr = self._sock.recvfrom(65535)
            except OSError:                 # nothing waiting
                break
            self._handle(packet, addr)
        self._timers()
        self._release()

    def _release(self):
        """Send the held datagrams whose delay has passed."""
        now = time.monotonic()
        while self._delayed and self._delayed[0][0] <= now:
            _, packet, addr = self._delayed.popleft()
            self._transmit(packet, addr)

    def _raw_send(self, packet, addr):
        if random.random() < self._loss:
            return
        if self._delay > 0:
            self._delayed.append((time.monotonic() + self._delay, packet, addr))
        else:
            self._transmit(packet, addr)

    def _transmit(self, packet, addr):
        try:
            self._sock.sendto(packet, addr)
        except OSError:
            pass                            # same as a lost packet

    def _send_head(self, addr, state):
        state.in_flight = True
        state.retries = 0
        state.sent_at = time.monotonic()
        self._raw_send(_pack(DATA, state.session, state.send_seq,
                             state.outbox[0]), addr)

    def _close_peer(self, state):
        state.connected = False
        state.closed = True
        state.dropped += len(state.outbox)
        state.outbox.clear()
        state.in_flight = False

    def _handle(self, packet, addr):
        parsed = _unpack(packet)
        if parsed is None:
            return                          # corrupt: sender will retransmit
        kind, session, seq, data = parsed
        state = self._peers.get(addr)

        if kind == SYN:
            if not self._hosting:
                return
            if state is None or state.session != session:
                state = self._peers[addr] = _Peer(session)
                state.connected = True
            if state.connected:
                state.last_heard = time.monotonic()
                self._raw_send(_pack(SYNACK, session), addr)
            return

        if state is None or state.session != session or state.closed:
            return
        if kind == SYNACK:
            if not state.connected:
                state.connected = True
                state.last_heard = time.monotonic()
            return
        if not state.connected:
            return

        now = state.last_heard = time.monotonic()
        if kind == DATA:
            if len(data) > MAX_DATA:
                return
            previous = (state.recv_seq - 1) & 0xFFFFFFFF
            if seq == state.recv_seq:
                self._inbox.append((addr, data))
                state.recv_seq = (seq + 1) & 0xFFFFFFFF
                state.received += 1
                self._raw_send(_pack(ACK, session, seq), addr)
            elif seq == previous:           # duplicate: our ACK was lost
                self._raw_send(_pack(ACK, session, seq), addr)
        elif kind == ACK:
            if state.in_flight and seq == state.send_seq:
                if state.retries == 0:      # Karn: never time a resent packet
                    state.add_rtt(now - state.sent_at)
                state.outbox.popleft()
                state.send_seq = (seq + 1) & 0xFFFFFFFF
                state.in_flight = False
                if state.outbox:
                    self._send_head(addr, state)
        elif kind == PING:
            self._raw_send(_pack(PONG, session, seq), addr)
        elif kind == FIN:
            self._close_peer(state)

    def _timers(self):
        now = time.monotonic()
        for addr, state in self._peers.items():
            if not state.connected:
                continue
            if now - state.last_heard > PEER_TIMEOUT:
                self._close_peer(state)
                continue
            if state.in_flight and now - state.sent_at >= state.rto:
                if state.retries >= MAX_RETRIES:
                    self._close_peer(state)
                    continue
                state.retries += 1
                state.resent += 1
                state.rto = min(MAX_RTO, state.rto * 2)
                state.sent_at = now
                self._raw_send(_pack(DATA, state.session, state.send_seq,
                                     state.outbox[0]), addr)
            if (now - state.last_heard >= PING_IDLE
                    and now - state.last_ping >= PING_IDLE):
                state.last_ping = now
                self._raw_send(_pack(PING, state.session), addr)