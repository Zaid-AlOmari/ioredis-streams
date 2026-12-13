import 'mocha';
import { expect } from 'chai';
import Redis from 'ioredis';
import { RedisStreams } from '../src/redis-streams';

// Runs against a real Redis only when REDIS_IT_HOST is set (see stream-consumer.integration.spec.ts).
// The password test also needs REDIS_IT_AUTH_PORT and REDIS_IT_AUTH_PASSWORD, e.g.
//   docker run --rm -d -p 6473:6379 redis:7 redis-server --requirepass secret
const host = process.env.REDIS_IT_HOST;
const port = parseInt(process.env.REDIS_IT_PORT || '6379');
const authPort = parseInt(process.env.REDIS_IT_AUTH_PORT || '0');
const authPassword = process.env.REDIS_IT_AUTH_PASSWORD;
const describeIt = host ? describe : describe.skip;

const silent: any = { trace: () => {}, debug: () => {}, info: () => {}, warn: () => {}, error: () => {} };
const wait = (ms: number) => new Promise(r => setTimeout(r, ms));

async function until(cond: () => boolean | Promise<boolean>, timeout = 10000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > timeout) throw new Error('Timed out waiting for condition');
    await wait(25);
  }
}

describeIt('RedisStreams (integration, real Redis)', function () {
  this.timeout(30000);

  let admin: Redis.Redis;
  let stream: string;
  const instances: RedisStreams[] = [];
  const streams = (consumerName: string, extra: any = {}) => {
    const rs = new RedisStreams('it-service', {
      redis: { host: host!, port }, logger: silent, consumerName, ...extra,
    });
    instances.push(rs);
    return rs;
  };
  const fast = { claimIdleTime: 300, readBlockTime: 100, batchSize: 5 };
  const connections = async () => String(await (admin as any).client('LIST')).trim().split('\n').length;

  beforeEach(() => {
    admin = new Redis({ host, port });
    stream = `it-rs-${Date.now()}-${Math.random().toString(16).slice(2)}`;
  });

  afterEach(async () => {
    await Promise.all(instances.splice(0).map(rs => rs.close()));
    await admin.del(stream);
    admin.disconnect();
  });

  it('a slow message does not hold back the acks of its batch (no duplicate processing)', async () => {
    const runs: Record<string, number> = {};
    const handler = async (_id: string, event: any) => {
      runs[event.data.id] = (runs[event.data.id] || 0) + 1;
      if (event.data.id === 'slow') await wait(1200); // > claimIdleTime: the batch stays open
    };
    const a = streams('pod-a').group('g').stream(stream, fast);
    a.handle('*', handler);
    await a.consume();
    const producer = streams('producer').group('g').stream(stream, fast);
    const flush = producer.produceMany(
      ...['slow', 'f1', 'f2', 'f3', 'f4'].map(id => ({ name: 'job', v: '1', time: Date.now(), data: { id } })),
    ).flush();
    await flush;
    await until(() => Object.keys(runs).length === 5); // pod-a read the whole batch
    await wait(400); // the fast messages are now idle > claimIdleTime if they were not acked

    const b = streams('pod-b').group('g').stream(stream, fast);
    b.handle('*', handler);
    await b.consume();
    await wait(1500);

    expect([runs.f1, runs.f2, runs.f3, runs.f4]).to.deep.equal([1, 1, 1, 1]);
  });

  it('close() releases every connection it opened', async () => {
    const before = await connections();
    const rs = streams('pod-close');
    const s1 = rs.group('g').stream(stream, fast);
    const s2 = rs.group('g').stream(`${stream}-2`, fast);
    s1.handle('*', async () => undefined);
    s2.handle('*', async () => undefined);
    await s1.consume();
    await s2.consume();
    await s1.produce({ name: 'x', v: '1', time: 1, data: {} });
    await (s1.produce({ name: 'p', v: '1', time: 1, data: {}, wait: { source: 'nobody' } }) as any)
      .wait(50).catch(() => undefined);
    expect(await connections()).to.equal(before + 4); // producer, 2 consumers, reply subscriber

    await rs.close();
    await until(async () => (await connections()) === before, 3000);
    await admin.del(`${stream}-2`);
  });

  it('continue() resumes consuming after stop()', async () => {
    const seen: string[] = [];
    const s = streams('pod-c').group('g').stream(stream, fast);
    s.handle('*', async (_id, event: any) => { seen.push(event.data.id); });
    const { stop, continue: resume } = await s.consume();
    await s.produce({ name: 'job', v: '1', time: Date.now(), data: { id: 'before' } });
    await until(() => seen.includes('before'));
    await stop();
    resume();
    await s.produce({ name: 'job', v: '1', time: Date.now(), data: { id: 'after' } });
    await until(() => seen.includes('after'), 3000);
  });

  it('concurrent wait() calls on the same reply channel each get their own reply, over one connection', async () => {
    const replier = streams('replier').group('responders').stream(stream, fast);
    replier.handle('ping', async (_id, event: any) => event.data.n);
    await replier.consume();

    const requester = streams('requester').group('requesters').stream(stream, fast);
    await wait(200); // let the requester's own consumer connection finish connecting before counting
    const before = await connections();
    // Same name, time and source: the same reply channel for all 20 requests.
    const results = await Promise.all(Array.from({ length: 20 }, (_, n) =>
      (requester.produce({ name: 'ping', v: '1', time: 42, data: { n }, wait: { source: 'it' } }) as any).wait(5000)));
    expect(results).to.deep.equal(Array.from({ length: 20 }, (_, n) => n));
    expect(await connections()).to.be.at.most(before + 2); // producer + one shared subscriber
  });

  (authPort && authPassword ? it : it.skip)('connects with a password (any ioredis option)', async () => {
    const authAdmin = new Redis({ host, port: authPort, password: authPassword });
    const rs = new RedisStreams('it-auth', {
      redis: { host: host!, port: authPort, password: authPassword }, logger: silent, consumerName: 'pod-auth',
    });
    instances.push(rs);
    const seen: string[] = [];
    const s = rs.group('g').stream(stream, fast);
    s.handle('*', async (_id, event: any) => { seen.push(event.data.id); });
    await s.consume();
    await s.produce({ name: 'job', v: '1', time: Date.now(), data: { id: 'authed' } });
    await until(() => seen.includes('authed'), 3000);
    await authAdmin.del(stream);
    authAdmin.disconnect();
  });
});
