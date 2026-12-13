# Upgrading to 3.0.0

3.0.0 changes how fast a consumer retries failed (pending) messages. The public API and configuration are unchanged; it is a major version because the retry pacing changes behaviour that callers may rely on.

## What changed

- **Continuous claiming.** 2.x claimed at most `batchSize` messages per `claimIdleTime` per consumer (5 per 15 s by default, about 28,800 a day), however fast the handler was. 3.0 starts the next claim pass right away when a pass filled its batch, or hit its page limit while still clearing entries. A retry backlog therefore drains as fast as the handler processes it. Between such passes the consumer does one non-blocking read of new messages, so new traffic is not starved.
- **Per-message retry delay is unchanged.** A failed message still waits at least `claimIdleTime` before its next delivery (XCLAIM min-idle-time), so failing messages are not retried in a tight loop, and dead-lettering takes at least `maxRetries × claimIdleTime` as before.
- **Redis-side idle filter.** On Redis >= 6.2 the claim pass uses `XPENDING ... IDLE <claimIdleTime>`, so Redis skips entries that are not idle yet. On older servers the first rejected call switches the consumer to plain `XPENDING` with client-side filtering (logged once at `info`).
- Everything from 2.2.0 is included: the PEL cursor and acking of pending entries whose stream entry was trimmed or deleted.

## Measured

Real Redis 7.2.1 (and 6.2 where noted) in Docker on a laptop, a "killed" consumer holding the backlog, one consumer draining it. Reproduce with [`bench/claim-harness.js`](../bench/claim-harness.js).

| Backlog | 2.1.1 | 2.2.0 | 3.0.0 |
|---|---|---|---|
| 2,000 failed messages, batchSize 5, claimIdleTime 1 s | 5/s (not drained in 30 s) | 5/s | **2,849/s (drained in 0.7 s)** |
| same, claimIdleTime 15 s (the default) | 0.33/s | 0.33/s | **2,841/s (0.7 s)** |
| same, handler takes 20 ms | 5/s | 5/s | **194/s (10.3 s)** |
| 20,000 failed messages, batchSize 50 | 48/s | 48/s | **23,725/s (0.84 s)** |
| 100,000 trimmed pending entries, Redis 7.2 | ~5/s | 967/s | **124,069/s (0.81 s)** |
| 100,000 trimmed pending entries, Redis 6.2 | stuck after 5 | 966/s | **120,627/s (0.83 s)** |
| new messages while 20,000 retries wait (latency p50 / max) | 1 / 3 ms | 2 / 3 ms | **1 / 5 ms**, while 13,965 retries were processed |

With a slow handler the drain rate is `batchSize ÷ handler time` (5 ÷ 20 ms ≈ 250/s, measured 194/s); raise `batchSize` to drain faster.

## Upgrading a consumer

1. Bump the dependency, e.g. in `package.json`: `"ioredis-streams": "3.0.0"`, then `npm install`.
2. No code or config changes are needed.
3. Check that handlers cope with a burst: after an outage, every idle failed message is retried back to back, at handler speed. If a downstream (an API with rate limits, for example) cannot take that, limit the rate in the handler, or keep `batchSize` small.

## Behaviour to be aware of

- `XPENDING ... IDLE` walks the PEL inside Redis until it finds enough idle entries. Measured on Redis 7.2: about 46 ms per million pending entries that are not idle yet. That needs more than a million deliveries within one `claimIdleTime`; typical in-flight volumes cost under 1 ms.
- With several consumers, each runs its own claim passes; XCLAIM's min-idle-time makes sure only one of them gets each message.
