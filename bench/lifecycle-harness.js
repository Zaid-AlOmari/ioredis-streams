'use strict';
// Real-Redis scenarios for the 3.1 fixes, runnable against any built checkout (dist/ + node_modules/).
//
// usage:  npm run build && node bench/lifecycle-harness.js . <redisPort> <scenario>
// scenarios: slowBatch, continueAfterStop, waitCollision, connectionsAfterStop
const path = require('path');
const [libArg, port, scenario] = process.argv.slice(2);
const lib = path.resolve(libArg || '.');
const Redis = require(path.join(lib, 'node_modules/ioredis'));
const { RedisStreams } = require(path.join(lib, 'dist/redis-streams.js'));
const silent = { trace() {}, debug() {}, info() {}, warn() {}, error() {} };
const sleep = ms => new Promise(r => setTimeout(r, ms));
const admin = new Redis({ host: '127.0.0.1', port: +port });
const stream = `v31-${scenario}-${Date.now()}`;
const fast = { claimIdleTime: 300, readBlockTime: 100, batchSize: 5 };
const rs = name => new RedisStreams(name, { redis: { host: '127.0.0.1', port: +port }, logger: silent });
const conns = async () => String(await admin.client('LIST')).trim().split('\n').length;
const out = r => { console.log(JSON.stringify({ scenario, lib: path.basename(lib), ...r })); };

const scenarios = {
  async slowBatch() {
    const runs = {};
    const handler = async (_id, e) => { runs[e.data.id] = (runs[e.data.id] || 0) + 1; if (e.data.id === 'slow') await sleep(1200); };
    const a = rs('pod-a').group('g').stream(stream, fast); a.handle('*', handler); await a.consume();
    await rs('producer').group('g').stream(stream, fast).produceMany(
      ...['slow', 'f1', 'f2', 'f3', 'f4'].map(id => ({ name: 'job', v: '1', time: Date.now(), data: { id } }))).flush();
    while (Object.keys(runs).length < 5) await sleep(20);
    await sleep(400);
    const b = rs('pod-b').group('g').stream(stream, fast); b.handle('*', handler); await b.consume();
    await sleep(1500);
    out({ fastMessageRuns: [runs.f1, runs.f2, runs.f3, runs.f4] });
  },
  async continueAfterStop() {
    const seen = [];
    const s = rs('pod-c').group('g').stream(stream, fast);
    s.handle('*', async (_id, e) => { seen.push(e.data.id); });
    const { stop, continue: resume } = await s.consume();
    await stop(); resume();
    await s.produce({ name: 'job', v: '1', time: Date.now(), data: { id: 'after' } });
    await sleep(1500);
    out({ processedAfterContinue: seen.includes('after') });
  },
  async waitCollision() {
    const replier = rs('replier').group('responders').stream(stream, fast);
    replier.handle('ping', async (_id, e) => e.data.n); await replier.consume();
    const requester = rs('requester').group('requesters').stream(stream, fast);
    await sleep(200);
    const before = await conns();
    let peak = before;
    const watcher = setInterval(async () => { peak = Math.max(peak, await conns()); }, 10);
    const results = await Promise.all(Array.from({ length: 20 }, (_, n) =>
      requester.produce({ name: 'ping', v: '1', time: 42, data: { n }, wait: { source: 'it' } }).wait(5000).catch(e => e.message)));
    clearInterval(watcher);
    const wrong = results.filter((r, n) => r !== n).length;
    out({ requests: 20, wrongReplies: wrong, extraConnectionsAtPeak: peak - before });
  },
  async connectionsAfterStop() {
    const before = await conns();
    const r = rs('pod-d');
    const s = r.group('g').stream(stream, fast); s.handle('*', async () => undefined);
    const { stop } = await s.consume();
    await s.produce({ name: 'x', v: '1', time: 1, data: {} });
    await sleep(200);
    const during = await conns();
    await stop();
    if (typeof r.close === 'function') await r.close();
    await sleep(500);
    out({ connectionsOpened: during - before, leftOpenAfterShutdown: (await conns()) - before,
      hasClose: typeof r.close === 'function' });
  },
};
scenarios[scenario]().finally(async () => { await admin.del(stream); setTimeout(() => process.exit(0), 100); });
