"""Conformance test for transport.py.

  TRANSPORT_LOSS=0.1 python3 conformance.py             cases 1-7, this machine
  Add TRANSPORT_DELAY=17.5 for a simulated 35 ms round trip.
  python3 conformance.py serve 5000                     on the other cluster's VM
  TRANSPORT_LOSS=0.1 python3 conformance.py remote HOST 5000 [PING_MS]   case 8

Give PING_MS yourself if ICMP ping is blocked.
"""

import os
import re
import subprocess
import sys
import time

from transport import Transport

LOSS = os.environ.get("TRANSPORT_LOSS", "0")
DELAY = os.environ.get("TRANSPORT_DELAY", "0")


def report(number, name, ok, detail=""):
    print(f"[loss={LOSS} delay={DELAY}ms] case {number} {'PASS' if ok else 'FAIL'}: {name}"
          f"{' (' + detail + ')' if detail else ''}", flush=True)
    return ok


# A Transport only makes progress while it is being called, so every test
# transport in this process has to be serviced.
live, mail = [], {}


def pump():
    for transport in list(live):
        item = transport.recv(0)
        while item:
            mail[transport].append(item)
            item = transport.recv(0)
    time.sleep(0.0005)


def add(transport):
    live.append(transport)
    mail[transport] = []
    return transport


def remove(transport):
    transport.close()
    live.remove(transport)


def collect(transport, count, timeout=600):
    """Receive up to count messages before the deadline."""
    deadline = time.monotonic() + timeout
    while len(mail[transport]) < count and time.monotonic() < deadline:
        pump()
    got = mail[transport][:count]
    del mail[transport][:count]
    return got


def first(transport, timeout=20):
    got = collect(transport, 1, timeout)
    return got[0] if got else None


def start_host():
    for port in range(47200, 47300):
        host = Transport()
        try:
            host.bind(port)
            return add(host), port
        except OSError:
            pass
    sys.exit("no free port")


def join(host, port):
    """Connect a client and learn which host-side peer it is."""
    client = Transport()
    # connect() blocks and the host shares this process, so service the host
    # whenever the client waits.
    wait = client._wait
    client._wait = lambda seconds: (pump(), wait(0.001))
    server = client.connect("127.0.0.1", port)
    client._wait = wait
    add(client).send(server, b"hello")
    item = first(host)
    assert item and item[1] == b"hello", "client failed to join"
    return client, server, item[0]


def local_tests():
    results = []
    host, port = start_host()
    client, server, peer = join(host, port)

    for number, size in ((1, 1), (2, 1024)):
        data = os.urandom(size)
        client.send(server, data)
        item = first(host)
        results.append(report(number, f"{size}-byte message arrives unchanged",
                              item == (peer, data)))

    before = client.stats(server)["sent"]
    try:
        client.send(server, bytes(1025))
        raised = False
    except ValueError:
        raised = True
    silent = first(host, 0.5) is None
    results.append(report(3, "1025 bytes raises ValueError, nothing sent",
                          raised and silent
                          and client.stats(server)["sent"] == before))

    messages = [str(i).encode() for i in range(1000)]
    start = time.monotonic()
    for message in messages:
        client.send(server, message)
    got = [data for _, data in collect(host, 1000)]
    extra = first(host, 1.5)            # a late duplicate would show up here
    results.append(report(
        4, "1000 messages in order, once each",
        got == messages and extra is None,
        f"{len(got)} in {time.monotonic() - start:.1f}s, "
        f"{client.stats(server)['resent']} resent"))
    remove(client)

    # case 5: three peers, traffic in both directions, interleaved
    trio = [join(host, port) for _ in range(3)]
    for i in range(20):
        for n, (c, s, p) in enumerate(trio):
            host.send(p, f"to-{n}-{i}".encode())
            c.send(s, f"from-{n}-{i}".encode())
    ok = True
    for n, (c, _, _) in enumerate(trio):
        got = [data for _, data in collect(c, 20)]
        ok &= got == [f"to-{n}-{i}".encode() for i in range(20)]
        ok &= first(c, 0.3) is None
    inbound = collect(host, 60)
    for n, (_, _, p) in enumerate(trio):
        ok &= [d for a, d in inbound if a == p] == [
            f"from-{n}-{i}".encode() for i in range(20)]
    results.append(report(5, "three peers each get only their own messages", ok))

    idle = Transport()
    idle.bind(0)
    start = time.monotonic()
    item = idle.recv(timeout=0.05)
    elapsed = (time.monotonic() - start) * 1000
    idle.close()
    results.append(report(6, "recv(timeout=0.05) returns None in about 50 ms",
                          item is None and 45 <= elapsed <= 100,
                          f"{elapsed:.1f} ms"))

    # case 7: a separate process is killed, so it never says goodbye
    known = set(host.peers())
    victim = subprocess.Popen([sys.executable, __file__, "victim", str(port)])
    try:
        item = first(host)
        assert item and item[0] not in known, "victim failed to join"
        dead = item[0]
    finally:
        victim.kill()
        victim.wait()
    host.send(dead, b"are you there?")
    start = time.monotonic()
    while dead in host.peers() and time.monotonic() - start < 20:
        pump()
    took = time.monotonic() - start
    ok = dead not in host.peers() and host.stats(dead)["closed"]
    try:
        host.send(dead, b"x")
        ok = False
    except ConnectionError:
        pass
    for n, (c, s, p) in enumerate(trio):
        host.send(p, b"still here")
        c.send(s, f"yes-{n}".encode())
        reply = first(c)
        ok &= reply is not None and reply[1] == b"still here"
    ok &= sorted(d for _, d in collect(host, 3, 20)) == [
        b"yes-0", b"yes-1", b"yes-2"]
    results.append(report(7, "silent peer reported closed, others keep working",
                          ok, f"detected after {took:.1f}s"))

    for c, _, _ in trio:
        remove(c)
    remove(host)
    return all(results)


def serve(port):
    host = Transport()
    host.bind(port)
    print(f"serving on UDP port {port}; Ctrl-C to stop", flush=True)
    try:
        while True:
            host.receive(1)
    except KeyboardInterrupt:
        host.close()


def ping_ms(target):
    out = subprocess.run(["ping", "-c", "20", "-i", "0.2", "-q", target],
                         capture_output=True, text=True).stdout
    match = re.search(r"= [\d.]+/([\d.]+)/", out)
    if not match:
        sys.exit("ping got no replies; pass PING_MS as a fourth argument")
    return float(match.group(1))


def remote_test(target, port, measured=None):
    if float(DELAY):
        sys.exit("unset TRANSPORT_DELAY: ping does not see the simulated delay")
    reference = float(measured) if measured else ping_ms(target)
    client = Transport()
    server = client.connect(target, port, timeout=15)
    for _ in range(50):
        client.send(server, b"rtt probe")
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        client.recv(0.05)
    rtt = client.stats(server)["rtt_ms"]
    client.close()
    ok = rtt is not None and reference / 2 <= rtt <= reference * 2
    return report(8, "rtt_ms within a factor of two of ping", ok,
                  f"rtt_ms={rtt}, ping={reference} ms")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "local"
    if mode == "local":
        sys.exit(0 if local_tests() else 1)
    elif mode == "serve":
        serve(int(sys.argv[2]))
    elif mode == "remote":
        sys.exit(0 if remote_test(sys.argv[2], int(sys.argv[3]),
                                  *sys.argv[4:5]) else 1)
    elif mode == "victim":
        t = Transport()
        s = t.connect("127.0.0.1", int(sys.argv[2]))
        t.send(s, b"victim")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            t.recv(0.05)
    else:
        sys.exit(__doc__)