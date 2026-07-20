import argparse
import json
import math
import random
import time
from dataclasses import dataclass
from typing import Deque, Dict, List, Optional, Tuple
from collections import deque

import numpy as np
from confluent_kafka import Producer, Consumer, KafkaError


BOOTSTRAP = "127.0.0.1:9092"
TOPIC_SENSORS = "sensors.raw"
TOPIC_ALERTS = "sensors.alerts"


@dataclass
class SensorEvent:
    sensor_id: str
    ts_ms: int
    value: float

    def to_json(self) -> str:
        return json.dumps({"sensor_id": self.sensor_id, "ts_ms": self.ts_ms, "value": self.value})

    @staticmethod
    def from_json(s: str) -> "SensorEvent":
        obj = json.loads(s)
        return SensorEvent(sensor_id=obj["sensor_id"], ts_ms=int(obj["ts_ms"]), value=float(obj["value"]))


def ensure_topic_hint() -> None:
    # Redpanda domyślnie auto-tworzy topic przy pierwszym zapisie.
    # W “prawdziwym” Kafka czasem trzeba tworzyć ręcznie – opiszesz to w pracy.
    pass


def run_producer(rate_hz: float, sensors: int, anomaly_every: int) -> None:
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    base = [20.0 + random.random() * 5 for _ in range(sensors)]
    t0 = time.time()
    i = 0

    print(f"[produce] sending to {TOPIC_SENSORS} at ~{rate_hz} Hz, sensors={sensors}")
    while True:
        i += 1
        now_ms = int(time.time() * 1000)

        for s in range(sensors):
            # normalny sygnał + szum
            drift = 0.002 * (time.time() - t0)  # wolny dryf
            noise = random.gauss(0.0, 0.3)
            val = base[s] + drift + noise

            # wstrzyknięcie anomalii co N iteracji: skok / outlier
            if anomaly_every > 0 and i % anomaly_every == 0 and s == 0:
                val += random.choice([8.0, -8.0])  # skok

            ev = SensorEvent(sensor_id=f"S{s}", ts_ms=now_ms, value=val)
            p.produce(TOPIC_SENSORS, key=ev.sensor_id, value=ev.to_json())

        p.poll(0)
        time.sleep(max(0.0, (1.0 / rate_hz)))

def zscore_flag(values: List[float], x: float, z_thr: float = 2.5) -> bool:
    if len(values) < 10:
        return False
    mu = float(np.mean(values))
    sigma = float(np.std(values))
    if sigma < 1e-9:
        return False
    z = abs((x - mu) / sigma)
    return z >= z_thr

def mad_flag(values: List[float], x: float, k: float = 3.5) -> bool:
    if len(values) < 10:
        return False
    med = float(np.median(values))
    mad = float(np.median([abs(v - med) for v in values]))
    if mad < 1e-9:
        return False
    score = abs(x - med) / (1.4826 * mad)  # ~odpowiednik sigma
    return score >= k

class SlidingWindow:
    """Proste sliding window po czasie eventu (ts_ms)."""
    def __init__(self, window_ms: int):
        self.window_ms = window_ms
        self.buf: Deque[Tuple[int, float]] = deque()

    def add(self, ts_ms: int, value: float) -> None:
        self.buf.append((ts_ms, value))
        self.evict(ts_ms)

    def evict(self, now_ms: int) -> None:
        cutoff = now_ms - self.window_ms
        while self.buf and self.buf[0][0] < cutoff:
            self.buf.popleft()

    def values(self) -> List[float]:
        return [v for _, v in self.buf]

def run_detector(window_s: int, method: str) -> None:
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "detector-v2",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    p = Producer({"bootstrap.servers": BOOTSTRAP})

    c.subscribe([TOPIC_SENSORS])

    windows: Dict[str, SlidingWindow] = {}
    w_ms = int(window_s * 1000)

    print(f"[detect] method={method} window={window_s}s reading {TOPIC_SENSORS}, alerts -> {TOPIC_ALERTS}")
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print("[detect] Kafka error:", msg.error())
            continue

        ev = SensorEvent.from_json(msg.value().decode("utf-8"))
        print("[EV]", ev.sensor_id, ev.ts_ms, ev.value)
	
        win = windows.setdefault(ev.sensor_id, SlidingWindow(w_ms))
        vals = win.values()

        vals = win.values()
        is_anom = False
        if method == "zscore":
            is_anom = zscore_flag(vals, ev.value)
        elif method == "mad":
            is_anom = mad_flag(vals, ev.value)
        elif method == "threshold":
            # przykład progu “stałego” – do porównania w pracy
            is_anom = (ev.value > 30.0) or (ev.value < 10.0)
        else:
            raise ValueError("Unknown method")

        win.add(ev.ts_ms, ev.value)

        if is_anom:
            alert = {
                "sensor_id": ev.sensor_id,
                "ts_ms": ev.ts_ms,
                "value": ev.value,
                "method": method,
                "window_s": window_s,
                "type": "anomaly"
            }
            p.produce(TOPIC_ALERTS, key=ev.sensor_id, value=json.dumps(alert))
            p.poll(0)
            print("[ALERT]", alert)

def run_alert_view() -> None:
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "alerts-view",
        "auto.offset.reset": "earliest",
    })
    c.subscribe([TOPIC_ALERTS])
    print(f"[alerts] reading {TOPIC_ALERTS}")
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        print(msg.value().decode("utf-8"))

def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    p1 = sub.add_parser("produce")
    p1.add_argument("--rate", type=float, default=1.0, help="events per second per sensor (approx)")
    p1.add_argument("--sensors", type=int, default=3)
    p1.add_argument("--anomaly-every", type=int, default=25, help="inject anomaly every N iterations (0=off)")

    p2 = sub.add_parser("detect")
    p2.add_argument("--window", type=int, default=10, help="window size in seconds")
    p2.add_argument("--method", choices=["threshold", "zscore", "mad"], default="zscore")

    p3 = sub.add_parser("alerts")

    args = ap.parse_args()
    ensure_topic_hint()

    if args.cmd == "produce":
        run_producer(args.rate, args.sensors, args.anomaly_every)
    elif args.cmd == "detect":
        run_detector(args.window, args.method)
    elif args.cmd == "alerts":
        run_alert_view()

if __name__ == "__main__":
    main()

