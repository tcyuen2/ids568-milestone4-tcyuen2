# Streaming Pipeline Report — Milestone 4 Bonus
**Course:** MLOps — Module 5
**NetID:** [your_netid]

> Replace every `___` placeholder with measured values before submitting.

---

## 1. Architecture Overview

```
producer.py  ──events──►  EVENT_QUEUE (Python queue.Queue)  ──events──►  consumer.py
   │                          │                                              │
   │  configurable rate       │  maxsize=100,000 (backpressure cap)          │
   │  burst simulation        │                                              │
   └──────────────────────────┘                                              │
                                                               Tumbling windows (10 s)
                                                               ├─ revenue aggregation
                                                               ├─ unique users
                                                               ├─ latency p50/p95/p99
                                                               └─ per-category breakdown
```

**Delivery semantics:** At-least-once.
- Events dropped due to a full queue are counted and reported.
- Consumer crash leaves unprocessed events in the queue; restarting the
  consumer re-processes them (no deduplication in this implementation).
- For exactly-once: persist processed `seq` numbers to a durable store
  (e.g. SQLite or Redis) and skip duplicates on consumer restart.

---

## 2. Latency Distribution Under Load

### 2.1 Results Table

| Load level | Rate (ev/s) | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ev/s) | Drop rate |
|------------|:-----------:|:--------:|:--------:|:--------:|:-----------------:|:---------:|
| Low        | 100         | ___      | ___      | ___      | ___               | 0%        |
| Medium     | 1 000       | ___      | ___      | ___      | ___               | 0%        |
| High       | 5 000       | ___      | ___      | ___      | ___               | ___%      |
| Breaking   | 10 000      | ___      | ___      | ___      | ___               | ___%      |

### 2.2 Observations

- At **100 ev/s** the system is entirely I/O-idle; p99 latency is dominated
  by Python interpreter overhead (~___ ms).
- At **1 000 ev/s** the consumer begins to accumulate a small lag of
  ~___ events per window; latency climbs to ~___ ms p99.
- At **___ ev/s** the queue depth grows monotonically; this is the
  **breaking point** where the consumer can no longer drain the queue
  between windows.
- The burst pattern (2× rate for 2 s every 20 s) causes a latency spike
  of ~___× compared to steady-state, recovering within ___ seconds.

### 2.3 Throughput vs. Latency Graph

```
Latency p99 (ms)
│
___│                                              ●  (10K ev/s)
   │
___│                              ●  (5K ev/s)
   │
___│              ●  (1K ev/s)
   │
___│  ●  (100 ev/s)
   └──────────────────────────────────────────────► Rate (ev/s)
      100        1K          5K         10K
```

*(Replace ASCII sketch with an actual matplotlib chart if possible)*

---

## 3. Backpressure Demonstration

**How backpressure manifests in this system:**

The shared `queue.Queue` has `maxsize=100,000`.  When the producer emits
events faster than the consumer can process them:

1. Queue depth grows from 0 towards 100,000.
2. `put_nowait()` begins raising `queue.Full`; events are dropped.
3. The producer tracks `dropped` count and reports the drop rate at exit.

**Measured breaking point:**
- At ___ ev/s the queue fills completely within ___ seconds.
- Drop rate reaches ___% within ___ seconds of saturation.
- Consumer throughput plateaus at ~___ ev/s (CPU-bound ceiling).

**Queue depth over time at 10 000 ev/s:**

```
Queue depth
100K │                          ●●●●●●●●●●●●●●●● (saturated)
     │                      ●●●
 50K │                  ●●●
     │              ●●●
     │          ●●●
     │      ●●●
   0 └──────────────────────────────────────────► Time (s)
      0    5    10   15   20   25   30
```

---

## 4. Failure Scenario Analysis

### 4.1 Consumer crash mid-window

**Scenario:** Consumer process is killed (SIGKILL) while processing a
10-second window.

**Behaviour with this implementation:**
- Events already dequeued and being aggregated are lost (in-memory state).
- Events still in the queue are preserved (queue survives if in a
  separate process or durable store).
- Restarting the consumer re-processes queued events from the point of
  crash.

**Data loss estimate:** Up to `throughput × time_in_window` events (≤ one
window's worth = ~___ events at ___ ev/s).

**Mitigation strategies:**
| Strategy | Trade-off |
|----------|-----------|
| Checkpoint window state to disk every N events | I/O overhead; reduces max data loss |
| Use durable queue (Kafka) | Survives process + host failure; adds ops complexity |
| Idempotent sink writes | Allows safe retry without duplication |
| Exactly-once via seq deduplication | ~10–20% throughput overhead |

### 4.2 Producer crash / restart

**Behaviour:** Consumer eventually times out waiting for events (after
`QUEUE_TIMEOUT` seconds) and flushes the last partial window gracefully.
No data loss — events already in the queue are processed before timeout.

### 4.3 Message reprocessing (at-least-once)

If the consumer is restarted after a crash with events still in the queue:
- Those events are processed again from the head of the queue.
- With at-least-once semantics, downstream aggregates may be double-counted.
- **Mitigation:** Track `seq` numbers in the sink; discard duplicates.

---

## 5. Throughput vs. Consistency Trade-offs

| Semantic | Implementation | Throughput impact | Use case |
|----------|---------------|:-----------------:|----------|
| At-most-once | Drop events on queue full | 0% overhead | Metrics, monitoring |
| At-least-once | Retry on consumer restart | ~5% overhead | Revenue, order events |
| Exactly-once | Seq deduplication + durable store | ~15–20% overhead | Financial transactions |

**This implementation uses at-least-once semantics** — appropriate for an
ML feature pipeline where occasional duplicate events shift aggregates by
< 0.01% and are acceptable.

---

## 6. Operational Considerations

### 6.1 Monitoring

| Metric | Tool | Alert threshold |
|--------|------|:---------------:|
| Queue depth | `EVENT_QUEUE.qsize()` logged per window | > 50,000 (50% full) |
| Drop rate | Producer exit log | > 1% |
| p99 latency | Per-window summary | > 500 ms |
| Consumer lag | Windows behind wall clock | > 2 windows |

### 6.2 Capacity planning

Given a target throughput of `T` ev/s and window size `W` seconds:
- Minimum queue size: `T × W × 2` (2× buffer for burst headroom)
- Consumer workers needed: `ceil(T / consumer_ceiling_ev_s)`
- Memory per worker: `T × W × avg_event_bytes` bytes in flight

For T=1 000 ev/s, W=10 s, avg_event=200 bytes:
- Queue size: 20,000 events (~4 MB) — well within `maxsize=100,000`
- Workers: 1 (consumer ceiling ~___ ev/s)
- Memory: ~2 MB in-flight

### 6.3 Scaling strategy

1. **Vertical:** Increase `queue.Queue(maxsize)` and give consumer more CPU.
2. **Horizontal:** Partition events by `user_id % N` into N independent
   queues each served by a separate consumer process.
3. **Durable queue (Kafka):** For production, replace the in-process queue
   with a Kafka topic.  This decouples producer and consumer lifecycles,
   provides replay, and enables horizontal scaling with consumer groups.
