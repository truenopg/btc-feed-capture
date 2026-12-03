#!/usr/bin/env python3
"""Live Binance collector: BTCUSDT spot + USD-M perp, bookTicker + aggTrade.

Every record carries the local receive time (recv_ns, time.time_ns(), UTC) and,
where the stream provides it, the exchange timestamp. Spot bookTicker has NO
exchange timestamp at all, only the update id `u`; that is why recv_ns exists.

Output: Parquet, partitioned  out/<venue>_<stream>/date=YYYY-MM-DD/hour=HH/part-<n>.parquet
Also: out/status.csv  (one row per 10 s per stream: message counts, last-message age)
      out/events.log  (connects, disconnects, stalls, flush errors)

Run:  python collector.py --out ./data
Stop: Ctrl-C (flushes buffers). Safe to restart: new part files, nothing is overwritten.
Keep the machine awake (macOS: caffeinate -i python collector.py; Windows: powercfg).
"""
import argparse, asyncio, json, os, signal, sys, time, itertools
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import websockets

# label: (venue, url). Binance routes USD-M futures streams by class: bookTicker on /public,
# aggTrade on /market. A subscription on the wrong path connects fine and delivers NOTHING
# (found the hard way), hence one connection per route and per-stream message counts.
CONNS = {
    "spot": ("spot", "wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/btcusdt@aggTrade"),
    "perp_public": ("perp", "wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker"),
    "perp_market": ("perp", "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade"),
}
VENUES = {"spot": 0, "perp": 0}
MIRROR = {"spot": "wss://data-stream.binance.vision/stream?streams=btcusdt@bookTicker/btcusdt@aggTrade"}

SCHEMAS = {
    "bookTicker": pa.schema([
        ("recv_ns", pa.int64()), ("exch_ts_ms", pa.int64()),  # exch_ts_ms: -1 if absent (spot)
        ("txn_ts_ms", pa.int64()), ("u", pa.int64()),
        ("bid", pa.float64()), ("bid_qty", pa.float64()),
        ("ask", pa.float64()), ("ask_qty", pa.float64()),
    ]),
    "aggTrade": pa.schema([
        ("recv_ns", pa.int64()), ("exch_ts_ms", pa.int64()), ("trade_ts_ms", pa.int64()),
        ("agg_id", pa.int64()), ("price", pa.float64()), ("qty", pa.float64()),
        ("first_id", pa.int64()), ("last_id", pa.int64()), ("buyer_is_maker", pa.bool_()),
    ]),
}

FLUSH_SECONDS = int(os.environ.get("FLUSH_S","300"))
STALL_SECONDS = 15       # no message on a venue for this long => reconnect
MAX_CONN_SECONDS = 23 * 3600  # Binance drops at 24h; reconnect ourselves first


class Sink:
    def __init__(self, out):
        self.out = out
        self.buf = {}  # (venue, stream) -> list of rows
        self.count = {}  # (venue, stream) -> total
        self.window = {}  # (venue, stream) -> msgs since last status row
        self.part = itertools.count(int(time.time()))
        os.makedirs(out, exist_ok=True)
        self.events = open(os.path.join(out, "events.log"), "a", buffering=1)
        new = not os.path.exists(os.path.join(out, "status.csv"))
        self.status = open(os.path.join(out, "status.csv"), "a", buffering=1)
        if new:
            self.status.write("recv_ns,venue,stream,msgs_10s,total,last_msg_age_s\n")
        self.last_msg = {}

    def log(self, msg):
        line = f"{datetime.now(timezone.utc).isoformat()} {msg}"
        print(line, flush=True)
        self.events.write(line + "\n")

    def add(self, venue, stream, row):
        k = (venue, stream)
        self.buf.setdefault(k, []).append(row)
        self.count[k] = self.count.get(k, 0) + 1
        self.window[k] = self.window.get(k, 0) + 1
        self.last_msg[k] = time.monotonic()

    def flush(self):
        for k, rows in list(self.buf.items()):
            if not rows:
                continue
            self.buf[k] = []
            venue, stream = k
            # partition by receive hour of the first row (UTC)
            by_hour = {}
            for r in rows:
                h = datetime.fromtimestamp(r[0] / 1e9, timezone.utc)
                by_hour.setdefault((h.strftime("%Y-%m-%d"), h.strftime("%H")), []).append(r)
            for (d, h), rs in by_hour.items():
                path = os.path.join(self.out, f"{venue}_{stream}", f"date={d}", f"hour={h}")
                os.makedirs(path, exist_ok=True)
                cols = list(zip(*rs))
                table = pa.Table.from_arrays(
                    [pa.array(c, type=f.type) for c, f in zip(cols, SCHEMAS[stream])],
                    schema=SCHEMAS[stream])
                fn = os.path.join(path, f"part-{next(self.part)}.parquet")
                try:
                    pq.write_table(table, fn + ".tmp", compression="zstd")
                    os.replace(fn + ".tmp", fn)
                except Exception as e:  # keep running; keep rows for retry
                    self.log(f"FLUSH_ERROR {venue}/{stream}: {e!r}")
                    self.buf[k] = rs + self.buf[k]


def parse(venue, msg, recv_ns, sink):
    d = msg.get("data", msg)
    s = d.get("e") or ("bookTicker" if "b" in d and "a" in d else None)
    if "a" in d and "b" in d and "u" in d and "p" not in d:  # bookTicker (spot has no 'e')
        sink.add(venue, "bookTicker", (
            recv_ns, int(d.get("E", -1)), int(d.get("T", -1)), int(d["u"]),
            float(d["b"]), float(d["B"]), float(d["a"]), float(d["A"])))
    elif d.get("e") == "aggTrade":
        sink.add(venue, "aggTrade", (
            recv_ns, int(d["E"]), int(d["T"]), int(d["a"]), float(d["p"]), float(d["q"]),
            int(d["f"]), int(d["l"]), bool(d["m"])))


async def run_venue(label, venue, url, sink, stop):
    backoff = 1
    use_mirror = False
    while not stop.is_set():
        u = MIRROR[label] if (use_mirror and label in MIRROR) else url
        try:
            sink.log(f"CONNECT {label} {u}")
            async with websockets.connect(u, ping_interval=20, ping_timeout=20, max_queue=None) as ws:
                t0 = time.monotonic()
                backoff = 1
                while not stop.is_set():
                    if time.monotonic() - t0 > MAX_CONN_SECONDS:
                        sink.log(f"ROTATE {label}")
                        break
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=STALL_SECONDS)
                    except asyncio.TimeoutError:
                        sink.log(f"STALL {label}: nothing for {STALL_SECONDS}s, reconnecting")
                        break
                    recv_ns = time.time_ns()
                    parse(venue, json.loads(raw), recv_ns, sink)
        except Exception as e:
            sink.log(f"DISCONNECT {label}: {e!r}")
            if "451" in repr(e) or "403" in repr(e):
                use_mirror = True
        if not stop.is_set():
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


async def housekeeping(sink, stop):
    last_flush = time.monotonic()
    while not stop.is_set():
        await asyncio.sleep(10)
        now_ns = time.time_ns()
        for venue in VENUES:
            for stream in SCHEMAS:
                k = (venue, stream)
                age = time.monotonic() - sink.last_msg.get(k, time.monotonic())
                n = sink.window.pop(k, 0)
                sink.status.write(f"{now_ns},{venue},{stream},{n},{sink.count.get(k, 0)},{age:.1f}\n")
                if n == 0:
                    sink.log(f"ALERT no {venue}/{stream} messages in last 10s")
        if time.monotonic() - last_flush > FLUSH_SECONDS:
            sink.flush()
            last_flush = time.monotonic()


async def main(out):
    sink = Sink(out)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass
    tasks = [asyncio.create_task(run_venue(l, v, u, sink, stop)) for l, (v, u) in CONNS.items()]
    tasks.append(asyncio.create_task(housekeeping(sink, stop)))
    try:
        await stop.wait()
    except KeyboardInterrupt:
        pass
    sink.log("STOPPING, flushing")
    for t in tasks:
        t.cancel()
    sink.flush()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="./data")
    a = ap.parse_args()
    try:
        asyncio.run(main(a.out))
    except KeyboardInterrupt:
        pass
