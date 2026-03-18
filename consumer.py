"""
consumer.py — Streaming Event Consumer for Milestone 4 (Bonus)
==============================================================
Reads events from the shared in-process queue produced by producer.py and
applies stateful 10-second tumbling-window aggregations.

Features:
  • Tumbling windows of configurable size (default 10 s)
  • Late-arrival tolerance (events up to LATE_THRESHOLD seconds late accepted)
  • Per-window latency percentiles: p50, p95, p99
  • Throughput tracking across windows
  • Crash-recovery simulation: re-run consumer after killing it and observe
    that the queue holds unprocessed events (at-least-once semantics)

Usage:
    # Combined load test (run in separate threads or processes):
    from producer import EVENT_QUEUE, produce, parse_args as producer_args
    from consumer import consume
    import threading
    t = threading.Thread(target=produce, args=(producer_args().parse_args(),))
    t.start(); consume()

    # Or just run consumer.py after producer.py has populated the queue.
"""

import statistics
import time
from collections import defaultdict

from producer import EVENT_QUEUE   # shared in-process queue


# ──────────────────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────────────────
WINDOW_SIZE_SEC = 10    # tumbling window width in seconds
LATE_THRESHOLD  = 2.0   # accept events up to this many seconds after window close
QUEUE_TIMEOUT   = WINDOW_SIZE_SEC + LATE_THRESHOLD + 1


# ──────────────────────────────────────────────────────────
# Window aggregation
# ──────────────────────────────────────────────────────────
def process_window(window_events: list, window_start: float, window_num: int) -> dict:
    """
    Aggregate a closed tumbling window and print a summary row.

    Stateful operations performed:
      • Total and average revenue
      • Unique user count
      • End-to-end latency percentiles (p50, p95, p99)
      • Per-category revenue breakdown
      • Throughput (events / window duration)

    Returns a dict of metrics for downstream storage / STREAMING_REPORT.
    """
    if not window_events:
        return {}

    now       = time.time()
    revenues  = [e["price"] * e["quantity"] for e in window_events]
    latencies = sorted(now - e["timestamp"] for e in window_events)

    # Percentile helper (linear interpolation not needed at this scale)
    def pct(data: list, p: float) -> float:
        idx = max(0, int(len(data) * p / 100) - 1)
        return round(data[idx] * 1000, 2)  # → ms

    user_counts = defaultdict(int)
    cat_revenue = defaultdict(float)
    for e in window_events:
        user_counts[e["user_id"]] += 1
        cat_revenue[e["category"]] += e["revenue"]

    metrics = {
        "window":          window_num,
        "window_start":    round(window_start, 3),
        "event_count":     len(window_events),
        "total_revenue":   round(sum(revenues), 2),
        "avg_revenue":     round(statistics.mean(revenues), 2),
        "unique_users":    len(user_counts),
        "p50_latency_ms":  pct(latencies, 50),
        "p95_latency_ms":  pct(latencies, 95),
        "p99_latency_ms":  pct(latencies, 99),
        "throughput_eps":  round(len(window_events) / WINDOW_SIZE_SEC, 1),
        "category_revenue":dict(cat_revenue),
    }

    # ── Pretty-print window summary ───────────────────────
    print(f"\n┌─ Window #{window_num:03d}  "
          f"[{window_start:.0f} → {window_start + WINDOW_SIZE_SEC:.0f}] ─────────────────────────┐")
    print(f"│  Events       : {metrics['event_count']:>8,}")
    print(f"│  Throughput   : {metrics['throughput_eps']:>8.1f} ev/s")
    print(f"│  Revenue      : ${metrics['total_revenue']:>12,.2f}  (avg ${metrics['avg_revenue']:.2f})")
    print(f"│  Unique users : {metrics['unique_users']:>8,}")
    print(f"│  Latency p50  : {metrics['p50_latency_ms']:>8.1f} ms")
    print(f"│  Latency p95  : {metrics['p95_latency_ms']:>8.1f} ms")
    print(f"│  Latency p99  : {metrics['p99_latency_ms']:>8.1f} ms")
    print(f"│  Queue depth  : {EVENT_QUEUE.qsize():>8,}")
    print(f"└{'─'*58}┘")

    return metrics


# ──────────────────────────────────────────────────────────
# Consumer loop
# ──────────────────────────────────────────────────────────
def consume() -> list:
    """
    Main consumer loop implementing tumbling-window stateful aggregation.

    Late-arrival policy
    -------------------
    Events whose timestamp falls within LATE_THRESHOLD seconds of the closed
    window boundary are added to that window rather than discarded.  This
    simulates a real streaming engine's watermark mechanism.

    Failure-recovery note
    ---------------------
    If the consumer crashes mid-window, unprocessed events remain in the
    queue.  Restarting the consumer will pick them up (at-least-once
    semantics).  For exactly-once, persist processed seq numbers to a
    durable store and deduplicate on restart.
    """
    print("[consumer] started — listening for events …")
    window_start   = None
    current_window = []
    window_num     = 0
    all_metrics    = []
    total_processed = 0
    late_events     = 0

    while True:
        try:
            event = EVENT_QUEUE.get(timeout=QUEUE_TIMEOUT)
        except Exception:
            # Timeout: flush whatever is in the current window and exit
            if current_window:
                m = process_window(current_window, window_start, window_num)
                all_metrics.append(m)
            break

        # Sentinel from producer — clean shutdown
        if event is None:
            if current_window:
                window_num += 1
                m = process_window(current_window, window_start, window_num)
                all_metrics.append(m)
            break

        event_time = event["timestamp"]

        # Initialise first window
        if window_start is None:
            window_start = event_time

        window_end = window_start + WINDOW_SIZE_SEC

        if event_time <= window_end:
            # Event belongs to the current window (on time)
            current_window.append(event)
            total_processed += 1

        elif event_time <= window_end + LATE_THRESHOLD:
            # Late arrival — still accepted into current window
            current_window.append(event)
            total_processed += 1
            late_events += 1

        else:
            # Event is beyond late threshold — close window, open new one
            window_num += 1
            m = process_window(current_window, window_start, window_num)
            all_metrics.append(m)

            # Roll forward window start to align with new event
            window_start   = event_time
            current_window = [event]
            total_processed += 1

    print(f"\n[consumer] done  — processed={total_processed:,}  "
          f"late_accepted={late_events:,}  windows={window_num}")
    return all_metrics


# ──────────────────────────────────────────────────────────
# Entry point (standalone mode — run after producer fills queue)
# ──────────────────────────────────────────────────────────
if __name__ == "__main__":
    consume()
