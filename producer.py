"""
producer.py — Streaming Event Producer for Milestone 4 (Bonus)
==============================================================
Generates synthetic e-commerce events at a configurable rate and places
them into a shared in-process queue consumed by consumer.py.

Simulates two traffic patterns:
  • Steady-state : constant rate (e.g. 100 events/sec)
  • Burst        : 2× rate every `--burst-every` seconds for 2 seconds

Usage:
    # Run producer standalone to inspect output:
    python producer.py --rate 500 --duration 30

    # For the combined load test, import EVENT_QUEUE and run both scripts
    # in separate threads (see run_load_test.py or STREAMING_REPORT.md).
"""

import argparse
import queue
import random
import time

# ── Shared queue (imported by consumer.py) ────────────────────────────────────
# maxsize caps memory usage; a full queue creates natural backpressure.
EVENT_QUEUE: queue.Queue = queue.Queue(maxsize=100_000)


# ──────────────────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Streaming event producer — Milestone 4")
    parser.add_argument("--rate",       type=int, default=100,
                        help="Target steady-state events/sec (default: 100)")
    parser.add_argument("--duration",   type=int, default=60,
                        help="Total run duration in seconds (default: 60)")
    parser.add_argument("--seed",       type=int, default=42,
                        help="Random seed for reproducibility (default: 42)")
    parser.add_argument("--burst-every",type=int, default=20,
                        help="Trigger a 2× burst every N seconds (default: 20)")
    return parser.parse_args()


# ──────────────────────────────────────────────────────────
# Event factory
# ──────────────────────────────────────────────────────────
CATEGORIES = ["electronics", "clothing", "food", "books", "sports"]


def make_event(seq: int, rng: random.Random) -> dict:
    """Build a single synthetic purchase event with a wall-clock timestamp."""
    price    = round(rng.uniform(1.0, 500.0), 2)
    quantity = rng.randint(1, 10)
    return {
        "seq":        seq,
        "user_id":    rng.randint(1, 10_000),
        "product_id": rng.randint(1, 1_000),
        "category":   rng.choice(CATEGORIES),
        "price":      price,
        "quantity":   quantity,
        "revenue":    round(price * quantity, 2),
        "timestamp":  time.time(),   # wall-clock for latency measurement
    }


# ──────────────────────────────────────────────────────────
# Producer loop
# ──────────────────────────────────────────────────────────
def produce(args: argparse.Namespace) -> None:
    """
    Emit events into EVENT_QUEUE at the target rate.

    Backpressure behaviour: if the queue is full, the event is dropped and
    counted so the STREAMING_REPORT can show the breaking point.
    """
    rng   = random.Random(args.seed)
    seq   = 0
    start = time.time()
    sent  = 0
    dropped = 0

    print(f"[producer] started — rate={args.rate} ev/s  "
          f"duration={args.duration}s  burst-every={args.burst_every}s")

    while (elapsed := time.time() - start) < args.duration:
        # Detect burst window (2 s every burst_every seconds)
        in_burst       = (int(elapsed) % args.burst_every) < 2
        effective_rate = args.rate * 2 if in_burst else args.rate
        interval       = 1.0 / effective_rate

        event = make_event(seq, rng)
        try:
            EVENT_QUEUE.put_nowait(event)
            sent += 1
        except queue.Full:
            dropped += 1   # backpressure: consumer cannot keep up

        seq += 1
        time.sleep(interval)

    # Sentinel tells the consumer to shut down cleanly
    EVENT_QUEUE.put(None)

    print(f"[producer] done  — sent={sent:,}  dropped={dropped:,}  "
          f"drop_rate={dropped/(sent+dropped)*100:.1f}%")


# ──────────────────────────────────────────────────────────
# Entry point
# ──────────────────────────────────────────────────────────
def main() -> None:
    args = parse_args()
    produce(args)


if __name__ == "__main__":
    main()
