# Upgrading to 3.1.0

3.1.0 fixes duplicate processing, connection leaks and request/reply mix-ups, and accepts any ioredis connection option. Existing code keeps working; two things are worth adopting (below).

## What changed

- **Each message is acked as soon as it succeeds** (parallel mode). Before, a batch was acked only after its slowest message finished. If that took longer than `claimIdleTime`, another consumer claimed the whole batch and processed the already-successful messages a second time. Messages that finish in the same event-loop turn still share one `XACK`.
- **`streams.close()`** stops every consumer (waiting for in-flight messages and their acks), then closes every Redis connection the instance opened. Before, nothing closed them, so a process that only called `stop()` kept its connections and did not exit on its own.
- **`continue()` resumes after `stop()`.** Before, it did nothing after a stop. Calling `start()` or `continue()` on a running consumer no longer starts a second reading loop.
- **Request/reply:** every `wait()` request carries a unique `wait.id`, and a reply reaches only the request it answers. Before, requests with the same event name, `time` and source (for example in the same millisecond) shared a reply channel and could receive each other's replies. All `wait()` calls of an instance now share one subscriber connection instead of opening a connection per call. Mixed versions work: older repliers echo the id back, and replies without an id are accepted as before.
- **Connection options:** `redis` accepts any ioredis option for a single node (`password`, `username`, `db`, `tls`, ...). The types previously allowed only `host` and `port`.
- **`consumerName` option:** the consumer name in every group. Defaults to `peerName`, as before.
- **Warnings** (via the logger) when a message has no handler and is acknowledged unprocessed (once per event name), when `handle()` replaces a handler for the same event, and when `stream()` is called again with a config that is ignored.
- **Package contents:** the npm package now contains only `dist/` (plus README, LICENSE and package.json), not the tests and docs: 27 files, 25.9 kB.

## Measured (real Redis 7.2.1, `bench/lifecycle-harness.js`)

| Scenario | 3.0.0 | 3.1.0 |
|---|---|---|
| 4 fast messages batched with 1 slow one (> claimIdleTime), second consumer present: runs per fast message | 2, 2, 2, 2 | 1, 1, 1, 1 |
| `continue()` after `stop()`, then a new message | never processed | processed |
| 20 concurrent `wait()` calls on one reply channel | 19 wrong replies, 21 extra connections | 0 wrong, 2 extra connections |
| connections left open after shutdown | 2 (no way to close them) | 0 with `close()` |

## Upgrading a consumer

1. Bump the dependency to `"ioredis-streams": "3.1.0"` and run `npm install`.
2. **Shut down with `close()`:** replace `await stop()` in your shutdown handler with `await streams.close()`.
3. **Check your consumer name is unique per process.** If you pass a service name as `peerName` (for example `new RedisStreams('my-service')`) and run more than one replica, set `consumerName` to something per process, such as `os.hostname()` (the pod name in Kubernetes). If `peerName` is already the pod name, nothing changes.
4. If the new warnings show events without handlers that you did mean to process, register handlers for them (or a `'*'` handler).
