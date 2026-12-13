import 'mocha';
import { expect } from 'chai';
import Redis from 'ioredis';
import { StreamConsumer } from '../src/stream-consumer';
import { ConsumerConfigs } from '../src/types';
import { IRedisClient } from '../src/redis-client';

// Runs against a real Redis only when REDIS_IT_HOST is set, e.g.
//   docker run --rm -d -p 6390:6379 redis:7 && REDIS_IT_HOST=localhost REDIS_IT_PORT=6390 npm test
const host = process.env.REDIS_IT_HOST;
const port = parseInt(process.env.REDIS_IT_PORT || '6379');
const describeIt = host ? describe : describe.skip;

const silent: any = { trace: () => {}, info: () => {}, warn: () => {}, error: () => {} };
const wait = (ms: number) => new Promise(r => setTimeout(r, ms));

async function until(cond: () => boolean | Promise<boolean>, timeout = 10000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > timeout) throw new Error('Timed out waiting for condition');
    await wait(50);
  }
}

describeIt('StreamConsumer (integration, real Redis)', function () {
  this.timeout(30000);

  let admin: Redis.Redis;
  const clients: Redis.Redis[] = [];
  let stream: string;
  const group = 'it-group';

  const newClient = () => {
    const c = new Redis({ host, port });
    clients.push(c);
    return c;
  };

  const makeConsumer = (
    peerName: string,
    handler: (id: string) => Promise<any>,
    overrides: Partial<ConsumerConfigs> = {},
  ) => new StreamConsumer(newClient() as unknown as IRedisClient, async (id) => handler(id), {
    streamName: stream,
    groupName: group,
    peerName,
    batchSize: 5,
    claimIdleTime: 300,
    readBlockTime: 100,
    mode: 'parallel',
    maxLen: 1000,
    logger: silent,
    ...overrides,
  });

  const consumerNames = async () =>
    ((await admin.xinfo('CONSUMERS', stream, group)) as any[]).map(c => c[1] as string);

  beforeEach(async () => {
    admin = newClient();
    stream = `it-stream-${Date.now()}-${Math.random().toString(16).slice(2)}`;
  });

  afterEach(async () => {
    await admin.del(stream);
    clients.splice(0).forEach(c => c.disconnect());
  });

  const pendingOf = async (consumer: string) =>
    (await admin.xpending(stream, group, '-', '+', 100, consumer)) as [string, string, number, number][];
  const payload = JSON.stringify({ name: 'evt', v: '1', time: 1, data: {} });

  it('does not lose a failed message on stop: the consumer is kept and another consumer retries it', async () => {
    const processedByB: string[] = [];

    const a = makeConsumer('pod-a', async () => { throw new Error('handler failed'); });
    await a.init();
    a.start();
    const id = await admin.xadd(stream, '*', 'evt', payload);

    // pod-a read the message, its handler failed, so it stays pending on pod-a
    await until(async () => (await pendingOf('pod-a')).length === 1);
    await a.dispose();

    // pod-a is kept, together with its pending message
    expect(await consumerNames()).to.include('pod-a');
    expect((await pendingOf('pod-a')).map(p => p[0])).to.deep.equal([id]);

    const b = makeConsumer('pod-b', async (msgId) => { processedByB.push(msgId); });
    await b.init();
    b.start();
    await until(() => processedByB.length > 0);
    await b.dispose();

    expect(processedByB).to.deep.equal([id]);
    expect(((await admin.xpending(stream, group)) as any[])[0]).to.equal(0);
  });

  it('acks pending entries trimmed out of the stream and still retries the newer failed message', async () => {
    const reader = newClient();
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    for (let i = 0; i < 12; i++) await admin.xadd(stream, '*', 'evt', payload);
    // a "killed" pod read them all and never acked; then MAXLEN trimmed them out of the stream
    await reader.xreadgroup('GROUP', group, 'killed', 'COUNT', 100, 'STREAMS', stream, '>');
    await admin.xtrim(stream, 'MAXLEN', 0);
    const fresh = await admin.xadd(stream, '*', 'evt', payload);
    await reader.xreadgroup('GROUP', group, 'killed', 'COUNT', 100, 'STREAMS', stream, '>');
    expect(((await admin.xpending(stream, group)) as any[])[0]).to.equal(13);

    const processed: string[] = [];
    const b = makeConsumer('pod-b', async (msgId) => { processed.push(msgId); });
    await b.init();
    b.start();
    await until(() => processed.length > 0, 5000);
    await until(async () => ((await admin.xpending(stream, group)) as any[])[0] === 0, 5000);
    await b.dispose();

    expect(processed).to.deep.equal([fresh]);
  });

  it('drains a retry backlog continuously instead of batchSize per claimIdleTime (v3)', async () => {
    const reader = newClient();
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    const pipe = admin.pipeline();
    for (let i = 0; i < 300; i++) pipe.xadd(stream, '*', 'evt', payload);
    await pipe.exec();
    await reader.xreadgroup('GROUP', group, 'killed', 'COUNT', 300, 'STREAMS', stream, '>');
    await wait(350); // idle > claimIdleTime (300ms)

    // 2.x pacing (5 per 300ms) would need ~18s for 300 entries
    let processed = 0;
    const b = makeConsumer('pod-b', async () => { processed++; });
    await b.init();
    const started = Date.now();
    b.start();
    await until(() => processed >= 300, 5000);
    const elapsed = Date.now() - started;
    await b.dispose();

    expect(elapsed).to.be.below(5000);
    expect(((await admin.xpending(stream, group)) as any[])[0]).to.equal(0);
  });

  it('periodic cleanup removes idle consumers with nothing pending and keeps those with pending messages', async () => {
    const reader = newClient();
    await admin.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    const id1 = await admin.xadd(stream, '*', 'evt', payload);
    await admin.xadd(stream, '*', 'evt', payload);
    // two "killed" consumers: one holding a pending message, one with nothing pending
    await reader.xreadgroup('GROUP', group, 'killed-with-pending', 'COUNT', 1, 'STREAMS', stream, '>');
    const read = await reader.xreadgroup('GROUP', group, 'killed-empty', 'COUNT', 1, 'STREAMS', stream, '>') as any;
    await reader.xack(stream, group, read[0][1][0][0]);

    // idle floor = 2 * (readBlockTime + claimIdleTime) = 2 * (100 + 300) = 800ms
    await wait(1000);
    const b = makeConsumer('pod-b', async () => undefined, {
      deadConsumerIdleTime: 1,
      deadConsumerCheckInterval: 100000,
    });
    b.lastTimePendingCheck = Date.now() + 60000; // keep pod-b from claiming, to observe the cleanup alone
    await b.init();
    b.start();
    await until(async () => !(await consumerNames()).includes('killed-empty'), 5000);
    await b.dispose();

    const names = await consumerNames();
    expect(names).to.not.include('killed-empty');
    expect(names).to.include('killed-with-pending');
    expect((await pendingOf('killed-with-pending')).map(p => p[0])).to.deep.equal([id1]);
  });

  it('cleanup runs on stop and removes consumers that became idle and empty', async () => {
    const processed: string[] = [];
    const a = makeConsumer('pod-a', async (msgId) => { processed.push(msgId); });
    await a.init();
    a.start();
    await admin.xadd(stream, '*', 'evt', payload);
    await until(() => processed.length === 1);
    await a.dispose();
    expect(await consumerNames()).to.include('pod-a');

    // pod-b only checks on startup and on stop (huge interval); idle floor = 2 * (100 + 300) = 800ms
    const b = makeConsumer('pod-b', async () => undefined, {
      deadConsumerIdleTime: 1,
      deadConsumerCheckInterval: 100000000,
    });
    await b.init();
    b.start();
    await wait(1000);
    expect(await consumerNames()).to.include('pod-a');
    await b.dispose();
    expect(await consumerNames()).to.not.include('pod-a');
  });
});
