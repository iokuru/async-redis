#!/usr/bin/env python3
import argparse
import random
import selectors
import socket
import statistics
import time


class RespParser:
    def __init__(self):
        self.buf = bytearray()
        self.pos = 0

    def feed(self, data):
        if self.pos > 0 and self.pos == len(self.buf):
            self.buf.clear()
            self.pos = 0
        elif self.pos > 65536:
            del self.buf[:self.pos]
            self.pos = 0
        self.buf.extend(data)

    def try_read_reply(self):
        saved = self.pos
        ok, val = self._parse_at()
        if not ok:
            self.pos = saved
            return False, None
        return True, val

    def _read_line(self):
        idx = self.buf.find(b"\r\n", self.pos)
        if idx == -1:
            return None
        line = bytes(self.buf[self.pos:idx])
        self.pos = idx + 2
        return line

    def _parse_at(self):
        line = self._read_line()
        if line is None:
            return False, None
        prefix = line[:1]
        payload = line[1:]
        if prefix in (b"+", b"-", b":"):
            return True, payload
        if prefix == b"$":
            n = int(payload)
            if n < 0:
                return True, None
            if len(self.buf) - self.pos < n + 2:
                return False, None
            data = bytes(self.buf[self.pos:self.pos + n])
            self.pos += n + 2
            return True, data
        if prefix == b"*":
            count = int(payload)
            if count < 0:
                return True, None
            items = []
            for _ in range(count):
                ok, item = self._parse_at()
                if not ok:
                    return False, None
                items.append(item)
            return True, items
        raise ValueError(f"bad resp prefix: {prefix!r}")


def encode_cmd(*parts):
    out = [f"*{len(parts)}\r\n".encode()]
    for p in parts:
        b = p if isinstance(p, bytes) else str(p).encode()
        out.append(f"${len(b)}\r\n".encode())
        out.append(b)
        out.append(b"\r\n")
    return b"".join(out)


def preload_keys(host, port, count):
    if count <= 0:
        return
    sock = socket.create_connection((host, port), timeout=30)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    parser = RespParser()
    batch = 500
    try:
        for start in range(0, count, batch):
            end = min(start + batch, count)
            cmds = b"".join(encode_cmd("SET", f"key:{i}", f"val:{i}") for i in range(start, end))
            sock.sendall(cmds)
            done = 0
            need = end - start
            while done < need:
                while done < need:
                    ok, _ = parser.try_read_reply()
                    if not ok:
                        break
                    done += 1
                if done < need:
                    chunk = sock.recv(65536)
                    if not chunk:
                        raise ConnectionError("unexpected eof")
                    parser.feed(chunk)
    finally:
        sock.close()


def percentile(sorted_vals, pct):
    if not sorted_vals:
        return 0.0
    idx = int((pct / 100.0) * (len(sorted_vals) - 1))
    return sorted_vals[idx]


class ClientState:
    def __init__(self, cid, sock, key_space, keys_pct):
        self.sock = sock
        self.rng = random.Random(cid + 1)
        self.key_space = key_space
        self.keys_pct = keys_pct
        self.parser = RespParser()
        self.out = bytearray()
        self.is_slow = False
        self.sent_at = 0.0

    def queue_next(self):
        roll = self.rng.random() * 100.0
        if roll < self.keys_pct:
            cmd = encode_cmd("KEYS", "*999*")
            self.is_slow = True
        elif roll < self.keys_pct + (100.0 - self.keys_pct) * 0.5:
            cmd = encode_cmd("GET", f"key:{self.rng.randrange(self.key_space)}")
            self.is_slow = False
        else:
            cmd = encode_cmd("SET", f"key:{self.rng.randrange(self.key_space)}", "value-payload")
            self.is_slow = False
        self.out.extend(cmd)
        self.sent_at = time.perf_counter()


def run_benchmark(args):
    preload_keys(args.host, args.port, args.preload)

    sel = selectors.DefaultSelector()
    key_space = max(args.preload, 1000)
    clients = []

    for i in range(args.connections):
        s = socket.create_connection((args.host, args.port), timeout=10)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.setblocking(False)
        c = ClientState(i, s, key_space, args.keys_pct)
        c.queue_next()
        sel.register(s, selectors.EVENT_READ | selectors.EVENT_WRITE, c)
        clients.append(c)

    all_lat_ms = []
    fast_lat_ms = []
    slow_lat_ms = []
    total_reqs = 0
    errors = 0

    t_start = time.perf_counter()
    stop_at = t_start + args.duration

    try:
        while time.perf_counter() < stop_at and clients:
            events = sel.select(timeout=0.05)
            now = time.perf_counter()
            for key, mask in events:
                c = key.data
                if mask & selectors.EVENT_WRITE and c.out:
                    try:
                        sent = c.sock.send(c.out)
                        del c.out[:sent]
                        if not c.out:
                            sel.modify(c.sock, selectors.EVENT_READ, c)
                    except OSError:
                        errors += 1
                        sel.unregister(c.sock)
                        c.sock.close()
                        clients.remove(c)
                        continue
                if mask & selectors.EVENT_READ:
                    try:
                        chunk = c.sock.recv(65536)
                    except BlockingIOError:
                        chunk = None
                    except OSError:
                        chunk = b""
                    if chunk == b"":
                        errors += 1
                        sel.unregister(c.sock)
                        c.sock.close()
                        clients.remove(c)
                        continue
                    if chunk:
                        c.parser.feed(chunk)
                        while True:
                            ok, _ = c.parser.try_read_reply()
                            if not ok:
                                break
                            dt_ms = (time.perf_counter() - c.sent_at) * 1000.0
                            total_reqs += 1
                            all_lat_ms.append(dt_ms)
                            if c.is_slow:
                                slow_lat_ms.append(dt_ms)
                            else:
                                fast_lat_ms.append(dt_ms)
                            if now < stop_at:
                                c.queue_next()
                                sel.modify(c.sock, selectors.EVENT_READ | selectors.EVENT_WRITE, c)
    finally:
        for c in clients:
            try:
                sel.unregister(c.sock)
            except Exception:
                pass
            c.sock.close()
        sel.close()

    elapsed = time.perf_counter() - t_start
    all_lat_ms.sort()
    fast_lat_ms.sort()
    slow_lat_ms.sort()

    rps = total_reqs / elapsed if elapsed > 0 else 0.0
    print(f"connections: {args.connections} duration: {elapsed:.2f}s preload: {args.preload} keys_pct: {args.keys_pct:.1f}%")
    print(f"requests: {total_reqs} errors: {errors} throughput: {rps:.1f} req/s")
    print(f"overall p50: {percentile(all_lat_ms, 50):.2f} ms p99: {percentile(all_lat_ms, 99):.2f} ms")
    if fast_lat_ms:
        print(f"fast (get/set) count: {len(fast_lat_ms)} p50: {percentile(fast_lat_ms, 50):.2f} ms p99: {percentile(fast_lat_ms, 99):.2f} ms mean: {statistics.mean(fast_lat_ms):.2f} ms")
    if slow_lat_ms:
        print(f"slow (keys) count: {len(slow_lat_ms)} p50: {percentile(slow_lat_ms, 50):.2f} ms p99: {percentile(slow_lat_ms, 99):.2f} ms")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=6379)
    p.add_argument("--connections", type=int, default=32)
    p.add_argument("--duration", type=float, default=5.0)
    p.add_argument("--preload", type=int, default=50000)
    p.add_argument("--keys-pct", type=float, default=2.0)
    args = p.parse_args()
    run_benchmark(args)


if __name__ == "__main__":
    main()
