'use strict';
// Real-Redis scenarios and drain benchmarks for the StreamConsumer claim path.
// Compare builds by pointing <libDir> at a built checkout (dist/ + node_modules/) of each version.
//
// usage:  npm run build && node bench/claim-harness.js . <redisPort> <scenario> [key=value ...]
// e.g.    docker run --rm -d -p 127.0.0.1:6472:6379 redis:7.2.1
//         node bench/claim-harness.js . 6472 drainLiveFull n=2000 claim=1000 batch=5
//
// scenarios: headOfLine, trimmed, waitError, drainLive, drainLiveFull, drainTrimmedFull, fairness
// options:   n (backlog size), claim (claimIdleTime ms), batch (batchSize), work (handler ms),
//            ms / max (run time / time limit), timeout (waitError)
const path = require('path');
const [libArg, portArg, scenario, ...rest] = process.argv.slice(2);
const libDir = path.resolve(libArg || '.');
const opts = Object.fromEntries(rest.map(kv => kv.split('=')).map(([k, v]) => [k, Number(v)]));
const Redis = require(path.join(libDir, 'node_modules/ioredis'));
const { StreamConsumer } = require(path.join(libDir, 'dist/stream-consumer.js'));
const { RedisStreams } = require(path.join(libDir, 'dist/redis-streams.js'));

const host = '127.0.0.1';
const port = Number(portArg);
const silent = { trace() {}, debug() {}, info() {}, warn() {}, error() {} };
const sleep = ms => new Promise(r => setTimeout(r, ms));
// Runs c until done() or maxMs; returns elapsed ms.
async function runUntil(c, done, maxMs) {
  await c.init();
  const started = Date.now();
  c.start();
  while (!(await done()) && Date.now() - started < maxMs) await sleep(20);
  const elapsed = Date.now() - started;
  await c.dispose();
  return elapsed;
}
const clients = [];
const client = () => { const c = new Redis({ host, port }); clients.push(c); return c; };
const admin = client();
const stream = `proof-${scenario}-${Date.now()}`;
const group = 'proof-group';
const payload = id => JSON.stringify({ name: 'evt', v: '1', time: 1, data: { id } });
const pelSize = async () => Number((await admin.xpending(stream, group))[0]);

let unhandled = 0;
process.on('unhandledRejection', () => { unhandled++; });

function consumer(handler, cfg = {}) {
  return new StreamConsumer(client(), async (_id, _event, obj) => handler(obj.data.id), {
    streamName: stream, groupName: group, peerName: 'pod-b',
    batchSize: 5, claimIdleTime: 300, readBlockTime: 100, mode: 'parallel', maxLen: 1000000,
    deadConsumerIdleTime: 0, logger: silent, ...cfg,
  });
}

// Adds n messages and has a "killed" consumer read them without acking: n pending entries.
async function pendOnKilled(n, tag) {
  for (let i = 0; i < n; i += 1000) {
    const p = admin.pipeline();
    for (let j = i; j < Math.min(n, i + 1000); j++) p.xadd(stream, '*', 'evt', payload(`${tag}-${j}`));
    await p.exec();
  }
  await admin.xreadgroup('GROUP', group, 'killed', 'COUNT', n, 'STREAMS', stream, '>');
}

async function run(c, ms) {
  await c.init();
  c.start();
  await sleep(ms);
  await c.dispose();
}

const scenarios = {
  // Bug 1: 5 oldest pending entries always fail (no dead letters); a newer failed message sits behind them.
  async headOfLine() {
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    await pendOnKilled(5, 'poison');
    await pendOnKilled(1, 'victim');
    await sleep(400); // all idle > claimIdleTime
    const attempts = {};
    const c = consumer(async id => {
      attempts[id] = (attempts[id] || 0) + 1;
      if (id.startsWith('poison')) throw new Error('poison');
    });
    await run(c, opts.ms || 5000);
    return { victimRetried: !!attempts['victim-0'], poisonAttempts: Object.entries(attempts)
      .filter(([k]) => k.startsWith('poison')).reduce((a, [, v]) => a + v, 0), pelAfter: await pelSize() };
  },

  // Bug 2: pending entries trimmed out of the stream (MAXLEN), then a newer failed message.
  async trimmed() {
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    await pendOnKilled(12, 'old');
    await admin.xtrim(stream, 'MAXLEN', 0);
    await pendOnKilled(1, 'fresh');
    await sleep(400);
    const pelBefore = await pelSize();
    const processed = [];
    await run(consumer(async id => { processed.push(id); }), opts.ms || 5000);
    return { pelBefore, freshRetried: processed.includes('fresh-0'), processed, pelAfter: await pelSize() };
  },

  // Bug 3: produce().wait() when SUBSCRIBE fails (ACL denies it).
  async waitError() {
    await admin.call('ACL', 'SETUSER', 'default', '-subscribe');
    try {
      const rs = new RedisStreams('proof', { redis: { host, port }, logger: silent });
      const s = rs.group(group).stream(stream);
      const started = Date.now();
      let error;
      try {
        await s.produce({ name: 'ping', v: '1', time: Date.now(), data: {}, wait: { source: 'proof' } })
          .wait(opts.timeout || 5000);
      } catch (e) { error = e.message; }
      const ms = Date.now() - started;
      await sleep(200);
      return { rejectedAfterMs: ms, error, unhandledRejections: unhandled };
    } finally {
      await admin.call('ACL', 'SETUSER', 'default', '+@all');
    }
  },

  // Time to drain n live failed messages (handler now succeeds, takes `work` ms each), up to `max` ms.
  async drainLiveFull() {
    const n = opts.n || 2000, claimIdleTime = opts.claim || 1000, work = opts.work || 0;
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    await pendOnKilled(n, 'live');
    await sleep(claimIdleTime + 100);
    let processed = 0;
    const ms = await runUntil(consumer(async () => { if (work) await sleep(work); processed++; },
      { claimIdleTime, batchSize: opts.batch || 5 }), async () => processed >= n, opts.max || 30000);
    return { n, batchSize: opts.batch || 5, claimIdleTime, workMs: work, processed, drained: processed >= n,
      seconds: +(ms / 1000).toFixed(2), perSecond: Math.round(processed / (ms / 1000)), pelAfter: await pelSize() };
  },

  // Time to clear n trimmed pending entries, up to `max` ms.
  async drainTrimmedFull() {
    const n = opts.n || 20000, claimIdleTime = opts.claim || 1000;
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    await pendOnKilled(n, 'gone');
    await admin.xtrim(stream, 'MAXLEN', 0);
    await sleep(claimIdleTime + 100);
    const ms = await runUntil(consumer(async () => {}, { claimIdleTime, batchSize: opts.batch || 5 }),
      async () => (await pelSize()) === 0, opts.max || 30000);
    const left = await pelSize();
    return { n, claimIdleTime, cleared: n - left, drained: left === 0, seconds: +(ms / 1000).toFixed(2),
      perSecond: Math.round((n - left) / (ms / 1000)) };
  },

  // New messages arriving every 50 ms while a backlog of n failed messages drains: their delivery latency.
  async fairness() {
    const n = opts.n || 20000, claimIdleTime = opts.claim || 1000;
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    await pendOnKilled(n, 'backlog');
    await sleep(claimIdleTime + 100);
    const sentAt = {}, latency = [];
    let backlogDone = 0;
    const c = consumer(async id => {
      if (id.startsWith('new-')) latency.push(Date.now() - sentAt[id]); else backlogDone++;
      if (opts.work) await sleep(opts.work);
    }, { claimIdleTime, batchSize: opts.batch || 5, readBlockTime: 1000 });
    await c.init();
    c.start();
    await sleep(200);
    for (let i = 0; i < 40; i++) {
      const id = `new-${i}`;
      sentAt[id] = Date.now();
      await admin.xadd(stream, '*', 'evt', payload(id));
      await sleep(50);
    }
    await sleep(2000);
    await c.dispose();
    latency.sort((a, b) => a - b);
    return { backlog: n, backlogProcessedMeanwhile: backlogDone, newDelivered: latency.length,
      newLatencyMs: { p50: latency[Math.floor(latency.length / 2)], max: latency[latency.length - 1] } };
  },

  // Throughput: n live failed messages waiting for retry; handler now succeeds.
  async drainLive() {
    const n = opts.n || 2000;
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    await pendOnKilled(n, 'live');
    const claimIdleTime = opts.claim || 1000;
    await sleep(claimIdleTime + 100);
    let processed = 0;
    const ms = opts.ms || 10000;
    await run(consumer(async () => { processed++; }, { claimIdleTime, batchSize: opts.batch || 5 }), ms);
    return { n, batchSize: opts.batch || 5, claimIdleTime, seconds: ms / 1000, processed,
      perSecond: +(processed / (ms / 1000)).toFixed(2), pelAfter: await pelSize() };
  },

  // Throughput: n pending entries already trimmed out of the stream.
  async drainTrimmed() {
    const n = opts.n || 20000;
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    await pendOnKilled(n, 'gone');
    await admin.xtrim(stream, 'MAXLEN', 0);
    const claimIdleTime = opts.claim || 1000;
    await sleep(claimIdleTime + 100);
    const ms = opts.ms || 10000;
    await run(consumer(async () => {}, { claimIdleTime, batchSize: opts.batch || 5 }), ms);
    const left = await pelSize();
    return { n, claimIdleTime, seconds: ms / 1000, cleared: n - left,
      perSecond: +((n - left) / (ms / 1000)).toFixed(1), pelAfter: left };
  },
};

(async () => {
  try {
    const result = await scenarios[scenario]();
    console.log(JSON.stringify({ scenario, redis: port, lib: path.basename(libDir), ...result }));
  } finally {
    await admin.del(stream).catch(() => {});
    clients.forEach(c => c.disconnect());
    setTimeout(() => process.exit(0), 100); // RedisStreams keeps its own connections open
  }
})().catch(e => { console.error(e); process.exit(1); });
