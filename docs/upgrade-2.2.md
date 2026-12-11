# Upgrading to 2.2.0

2.2.0 changes only how a consumer claims idle pending messages (`StreamConsumer.doClaim()`); the public API is unchanged.

## What changed

- **Claim cursor.** 2.1.x read the oldest `batchSize` entries of the PEL (`XPENDING - + batchSize`) on every pass. When those entries were not idle long enough, or kept failing without dead letters, every newer failed message was never retried and never dead-lettered. 2.2.0 walks the PEL with a cursor instead (pages of 100, up to 10 pages per pass) and wraps around at the end.
- **Deleted pending entries are acked.** A pending entry whose stream entry was trimmed by `MAXLEN` (or `XDEL`'d) cannot be processed. On Redis < 7, `XCLAIM` replies nil for it and leaves it in the PEL, so 2.1.x kept re-reading it forever. 2.2.0 acks such entries (logged at `debug`). Redis >= 7 already removes them during `XCLAIM`.
- `IRedisClient` gains an optional `xrange`. ioredis provides it. A custom client without it still compiles; it then acks only the nil replies whose position is unambiguous.

## Upgrading a consumer

1. Bump the dependency, e.g. in `package.json`: `"ioredis-streams": "2.2.0"`, then `npm install` to update the lockfile.
2. No code or config changes are needed.
3. On first start against a group with a large backlog of stale pending entries, each pass acks up to 1,000 trimmed entries per `claimIdleTime` per consumer and logs at `debug`. To clear millions at once, `XGROUP SETID` or a scripted `XACK` is faster; the consumer copes either way.

## Behaviour to be aware of

- Retry throughput is unchanged: at most `batchSize` live messages are claimed per `claimIdleTime` per consumer. A group whose failure rate exceeds that still builds a PEL backlog; raise `batchSize` or lower `claimIdleTime` for such streams.
