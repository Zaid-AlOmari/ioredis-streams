import 'mocha';
import { expect } from 'chai';
import sinon from 'sinon';
import { RedisStreams } from '../src/redis-streams';
import { StreamConsumer } from '../src/stream-consumer';
import { IRedisClient } from '../src/redis-client';
import { ConsumerConfigs, NamedEventHandler, RedisStreamsInputConfig, StreamConfigs } from '../src/types';
import { createFakeRedis, FakeRedis } from './helpers/fake-redis';

// ── Test helpers ──────────────────────────────────────────────────────────────

class TestRedisStreams extends RedisStreams {
  private _producer: IRedisClient;
  private _consumers: IRedisClient[];
  public capturedConsumer?: StreamConsumer;

  constructor(
    producer: IRedisClient,
    consumers: IRedisClient[] = [],
    config?: Partial<RedisStreamsInputConfig>,
  ) {
    super('test-peer', config ?? { redis: { host: 'fake', port: 1 } });
    this._producer = producer;
    this._consumers = [...consumers];
  }

  protected getProducerRedis(): IRedisClient { return this._producer; }
  protected getConsumerRedis(): IRedisClient { return this._consumers.shift() ?? this._producer; }

  protected registerConsumer(
    streamName: string,
    groupName: string,
    handlers: Map<string, NamedEventHandler>,
    config: ConsumerConfigs,
  ): StreamConsumer {
    const consumer = super.registerConsumer(streamName, groupName, handlers, config);
    this.capturedConsumer = consumer;
    return consumer;
  }

  // expose buildConsumerConfigs for testing deadLetters handler
  public buildConsumerConfigsPublic(streamName: string, groupName: string, config?: Partial<StreamConfigs>) {
    return (this as any).buildConsumerConfigs(streamName, groupName, config);
  }
}

function captureLogger() {
  const warns: string[] = [];
  const noop = () => undefined;
  const logger: any = { trace: noop, debug: noop, info: noop, error: noop, warn: (m: string) => { warns.push(m); } };
  return { logger, warns };
}

function makeEvent(name = 'click', data: any = {}) {
  return { name, v: '1.0.0', data, time: Date.now() };
}

// ── buildConfig ───────────────────────────────────────────────────────────────

describe('RedisStreams - buildConfig', () => {
  it('uses supplied host/port config', () => {
    const rs = new TestRedisStreams(createFakeRedis(), [], { redis: { host: 'h', port: 1234 } });
    expect((rs as any).config.redis).to.deep.equal({ host: 'h', port: 1234 });
  });

  it('parses cluster string from config', () => {
    const rs = new TestRedisStreams(createFakeRedis(), [], { redis: { cluster: 'n1:7001,n2:7002' } });
    expect((rs as any).config.redis).to.deep.equal([
      { host: 'n1', port: 7001 },
      { host: 'n2', port: 7002 },
    ]);
  });

  it('falls back to env vars when no redis config is supplied', () => {
    const orig = { host: process.env.REDIS_HOST, port: process.env.REDIS_PORT };
    process.env.REDIS_HOST = 'env-host';
    process.env.REDIS_PORT = '6379';
    try {
      const rs = new RedisStreams('test-peer'); // no config → reads from env vars
      expect((rs as any).config.redis.host).to.equal('env-host');
    } finally {
      if (orig.host !== undefined) process.env.REDIS_HOST = orig.host; else delete process.env.REDIS_HOST;
      if (orig.port !== undefined) process.env.REDIS_PORT = orig.port; else delete process.env.REDIS_PORT;
    }
  });

  it('stores deadLetters config when provided', () => {
    const rs = new TestRedisStreams(createFakeRedis(), [], {
      redis: { host: 'h', port: 1 },
      deadLetters: { stream: 'dl', maxRetries: 3, maxSize: 1000 },
    });
    expect((rs as any).config.deadLetters).to.exist;
    expect((rs as any).config.deadLetters.maxRetries).to.equal(3);
  });

  it('stores clusterOptions when provided', () => {
    const rs = new TestRedisStreams(createFakeRedis(), [], {
      redis: { cluster: 'n1:7001' },
      clusterOptions: { scaleReads: 'slave' },
    });
    expect((rs as any).config.clusterOptions).to.deep.equal({ scaleReads: 'slave' });
  });

  it('uses the provided logger instead of creating a default one', () => {
    const myLogger = { trace: () => {}, info: () => {}, error: () => {}, warn: () => {} };
    const rs = new TestRedisStreams(createFakeRedis(), [], {
      redis: { host: 'h', port: 1 },
      logger: myLogger as any,
    });
    expect((rs as any).config.logger).to.equal(myLogger);
  });
});

// ── group() / stream caching ──────────────────────────────────────────────────

describe('RedisStreams - group() and stream caching', () => {
  it('returns a ConsumerGroup with a stream() factory', () => {
    const rs = new TestRedisStreams(createFakeRedis());
    const group = rs.group('g');
    expect(group.stream).to.be.a('function');
  });

  it('returns the same StreamGroupConsumer on repeated stream() calls', () => {
    const rs = new TestRedisStreams(createFakeRedis());
    const group = rs.group('g');
    const s1 = group.stream('s');
    const s2 = group.stream('s');
    expect(s1).to.equal(s2);
  });

  it('returns different consumers for different stream names', () => {
    const rs = new TestRedisStreams(createFakeRedis());
    const group = rs.group('g');
    const s1 = group.stream('stream-a');
    const s2 = group.stream('stream-b');
    expect(s1).to.not.equal(s2);
  });
});

// ── getProducerRedis lazy caching ─────────────────────────────────────────────

describe('RedisStreams - producer client lazy caching', () => {
  it('returns the same producer instance on repeated calls', () => {
    const fakeProducer = createFakeRedis();
    // After overriding _producer via subclass we can verify caching:
    const rs2 = new TestRedisStreams(fakeProducer);
    const p1 = rs2['getProducerRedis']();
    const p2 = rs2['getProducerRedis']();
    expect(p1).to.equal(p2);
    expect(p1).to.equal(fakeProducer);
  });

  it('real getProducerRedis() creates and caches a new client on first call', () => {
    const rs = new RedisStreams('peer', { redis: { host: 'localhost', port: 6399 } });
    expect((rs as any)._producerRedis).to.be.undefined;
    const c1 = (rs as any).getProducerRedis();
    const c2 = (rs as any).getProducerRedis();
    expect(c1).to.exist;
    expect(c1).to.equal(c2);
    c1.disconnect();
  });

  it('real getConsumerRedis() creates a fresh client on each call', () => {
    const rs = new RedisStreams('peer', { redis: { host: 'localhost', port: 6399 } });
    const c1 = (rs as any).getConsumerRedis();
    const c2 = (rs as any).getConsumerRedis();
    expect(c1).to.exist;
    c1.disconnect();
    c2.disconnect();
  });
});

// ── produce() ────────────────────────────────────────────────────────────────

describe('RedisStreams - produce()', () => {
  it('executes a pipeline for a plain event', async () => {
    const fakeProducer = createFakeRedis();
    const fakePipe = fakeProducer.pipeline();
    fakeProducer.pipeline.resetHistory();
    fakeProducer.pipeline.callsFake(() => fakePipe);

    const rs = new TestRedisStreams(fakeProducer);
    const stream = rs.group('g').stream('s');
    await stream.produce(makeEvent());
    expect((fakePipe as any).exec.calledOnce).to.be.true;
  });

  // A subscriber fake that records the 'message' listener and lets a test publish on a channel.
  function subscriberFake() {
    const sub = createFakeRedis();
    let onMessage: ((channel: string, data: string) => void) | undefined;
    sub.on.withArgs('message').callsFake((_e: string, handler: any) => { onMessage = handler; return sub; });
    return { sub, publish: (channel: string, data: any) => onMessage!(channel, JSON.stringify(data)) };
  }
  // The event JSON written by the producer pipeline's XADD.
  const producedEvent = (pipe: any) => JSON.parse(pipe.xadd.lastCall.args[pipe.xadd.lastCall.args.length - 1]);
  const waitEvent = () => ({ name: 'ping', v: '1', data: {}, time: 1, wait: { source: 'svc' } });

  function setup(onExec?: (pipe: any) => void | Promise<any>) {
    const fakeProducer = createFakeRedis();
    const pipes: any[] = [];
    fakeProducer.pipeline.callsFake(() => {
      const pipe: any = createFakeRedis();
      pipe.xadd = sinon.stub().returns(pipe);
      pipe.exec = sinon.stub().callsFake(async () => { if (onExec) await onExec(pipe); return []; });
      pipes.push(pipe);
      return pipe;
    });
    const { sub, publish } = subscriberFake();
    const rs = new TestRedisStreams(fakeProducer, [createFakeRedis(), sub]);
    const stream = rs.group('g').stream('s');
    return { rs, stream, sub, publish, pipes, fakeProducer };
  }

  it('resolves wait() with the reply published on name_time_source and unsubscribes afterwards', async () => {
    let publish!: (channel: string, data: any) => void;
    const ctx = setup(pipe => publish('ping_1_svc', { reply: 'pong', wait: producedEvent(pipe).wait }));
    publish = ctx.publish;
    const result = await (ctx.stream.produce(waitEvent()) as any).wait(5000);
    expect(result).to.equal('pong');
    expect(ctx.sub.subscribe.calledOnceWith('ping_1_svc')).to.be.true;
    expect(ctx.sub.unsubscribe.calledOnceWith('ping_1_svc')).to.be.true;
    expect(ctx.sub.disconnect.called).to.be.false; // the subscriber connection is kept for the next wait()
  });

  it('adds a unique wait.id to the produced event and keeps a caller-supplied one', async () => {
    let publish!: (channel: string, data: any) => void;
    const ctx = setup(pipe => publish('ping_1_svc', { reply: 1, wait: producedEvent(pipe).wait }));
    publish = ctx.publish;
    await (ctx.stream.produce(waitEvent()) as any).wait(5000);
    await (ctx.stream.produce(waitEvent()) as any).wait(5000);
    const [a, b] = ctx.pipes.map(producedEvent);
    expect(a.wait.id).to.match(/^[0-9a-f]{16}$/);
    expect(b.wait.id).to.not.equal(a.wait.id);
    expect(a.wait.source).to.equal('svc');

    const mine = { ...waitEvent(), wait: { source: 'svc', id: 'my-id' } };
    await (ctx.stream.produce(mine) as any).wait(5000);
    expect(producedEvent(ctx.pipes[2]).wait.id).to.equal('my-id');
    expect(mine.wait.id).to.equal('my-id'); // the caller's object is not modified
  });

  it('ignores replies meant for another request on the same channel', async () => {
    let publish!: (channel: string, data: any) => void;
    const ctx = setup(pipe => {
      publish('ping_1_svc', { reply: 'not mine', wait: { source: 'svc', id: 'someone-else' } });
      publish('other_channel', { reply: 'not mine either' });
      publish('ping_1_svc', { reply: 'mine', wait: producedEvent(pipe).wait });
    });
    publish = ctx.publish;
    expect(await (ctx.stream.produce(waitEvent()) as any).wait(5000)).to.equal('mine');
  });

  it('ignores messages on the reply channel that are not JSON objects', async () => {
    let publishRaw!: (channel: string, data: string) => void;
    const ctx = setup(pipe => {
      publishRaw('ping_1_svc', 'not json');
      publishRaw('ping_1_svc', 'null');
      publishRaw('ping_1_svc', '42');
      publishRaw('ping_1_svc', JSON.stringify({ reply: 'ok', wait: producedEvent(pipe).wait }));
    });
    const onMessage = ctx.sub.on.withArgs('message');
    publishRaw = (channel, data) => onMessage.lastCall.args[1](channel, data);
    expect(await (ctx.stream.produce(waitEvent()) as any).wait(5000)).to.equal('ok');
  });

  it('accepts a reply that carries no wait object', async () => {
    let publish!: (channel: string, data: any) => void;
    const ctx = setup(() => publish('ping_1_svc', { reply: 'bare' }));
    publish = ctx.publish;
    expect(await (ctx.stream.produce(waitEvent()) as any).wait(5000)).to.equal('bare');
  });

  it('accepts a reply without an id (replier on an older version)', async () => {
    let publish!: (channel: string, data: any) => void;
    const ctx = setup(() => publish('ping_1_svc', { reply: 'legacy', wait: { source: 'svc' } }));
    publish = ctx.publish;
    expect(await (ctx.stream.produce(waitEvent()) as any).wait(5000)).to.equal('legacy');
  });

  it('shares one subscriber connection and one SUBSCRIBE between concurrent waits on a channel', async () => {
    const execs: any[] = [];
    const ctx = setup(pipe => { execs.push(pipe); });
    const first = (ctx.stream.produce(waitEvent()) as any).wait(5000);
    const second = (ctx.stream.produce(waitEvent()) as any).wait(5000);
    while (execs.length < 2) await new Promise(r => setTimeout(r, 1));
    ctx.publish('ping_1_svc', { reply: 'B', wait: producedEvent(execs[1]).wait });
    ctx.publish('ping_1_svc', { reply: 'A', wait: producedEvent(execs[0]).wait });
    expect(await first).to.equal('A');
    expect(await second).to.equal('B');
    expect(ctx.sub.subscribe.callCount).to.equal(1);
    expect(ctx.sub.unsubscribe.callCount).to.equal(1); // after the last waiter on the channel finished
  });

  it('rejects with the SUBSCRIBE error, and subscribes again on the next wait()', async () => {
    let publish!: (channel: string, data: any) => void;
    const ctx = setup(pipe => publish('ping_1_svc', { reply: 'ok', wait: producedEvent(pipe).wait }));
    publish = ctx.publish;
    ctx.sub.subscribe.onFirstCall().rejects(new Error('subscribe failed'));
    await expect((ctx.stream.produce(waitEvent()) as any).wait(5000)).to.be.rejectedWith('subscribe failed');
    expect(ctx.pipes[0].exec.called).to.be.false; // the event is not produced without a listener
    expect(await (ctx.stream.produce(waitEvent()) as any).wait(5000)).to.equal('ok');
    expect(ctx.sub.subscribe.callCount).to.equal(2);
  });

  it('rejects with the pipeline error when publishing the wait event fails, and unsubscribes', async () => {
    const ctx = setup(() => { throw new Error('exec failed'); });
    await expect((ctx.stream.produce(waitEvent()) as any).wait(5000)).to.be.rejectedWith('exec failed');
    expect(ctx.sub.unsubscribe.calledOnceWith('ping_1_svc')).to.be.true;
  });

  it('swallows an UNSUBSCRIBE failure', async () => {
    let publish!: (channel: string, data: any) => void;
    const ctx = setup(pipe => publish('ping_1_svc', { reply: 'ok', wait: producedEvent(pipe).wait }));
    publish = ctx.publish;
    ctx.sub.unsubscribe.rejects(new Error('gone'));
    expect(await (ctx.stream.produce(waitEvent()) as any).wait(5000)).to.equal('ok');
  });

  it('rejects with Timeout error when the reply does not arrive in time', async () => {
    const ctx = setup();
    await expect((ctx.stream.produce(waitEvent()) as any).wait(1)).to.be.rejectedWith('Timeout');
    expect(ctx.sub.unsubscribe.calledOnceWith('ping_1_svc')).to.be.true;
  });
});

// ── produceMany() / flush() ───────────────────────────────────────────────────

describe('RedisStreams - produceMany() + flush()', () => {
  it('batches multiple events into one pipeline and executes on flush', async () => {
    const fakeProducer = createFakeRedis();
    const fakeMulti = fakeProducer.multi();
    fakeProducer.multi.resetHistory();
    fakeProducer.multi.callsFake(() => fakeMulti);

    const rs = new TestRedisStreams(fakeProducer);
    const stream = rs.group('g').stream('s');

    await stream.produceMany(makeEvent('a'), makeEvent('b')).flush();
    expect((fakeMulti as any).exec.calledOnce).to.be.true;
    expect((fakeMulti as any).xadd.callCount).to.equal(2);
  });

  it('creates a fresh pipeline after each flush', async () => {
    const fakeProducer = createFakeRedis();
    const pipes: any[] = [];
    fakeProducer.multi.callsFake(() => {
      const p = fakeProducer.pipeline();
      pipes.push(p);
      return p;
    });

    const rs = new TestRedisStreams(fakeProducer);
    const stream = rs.group('g').stream('s');

    await stream.produceMany(makeEvent()).flush();
    await stream.produceMany(makeEvent()).flush();
    expect(pipes.length).to.be.at.least(2);
    expect(pipes[0]).to.not.equal(pipes[1]);
  });

  it('reuses the existing pipeline when produceMany is called again before flush', () => {
    const fakeProducer = createFakeRedis();
    const fakeMulti = fakeProducer.multi();
    fakeProducer.multi.resetHistory();
    fakeProducer.multi.callsFake(() => fakeMulti);

    const rs = new TestRedisStreams(fakeProducer);
    const stream = rs.group('g').stream('s');

    // Call produceMany twice without flushing — _currentPipeline already set on second call
    stream.produceMany(makeEvent('a'));
    stream.produceMany(makeEvent('b'));

    // multi() should only have been created once
    expect(fakeProducer.multi.callCount).to.equal(1);
    expect((fakeMulti as any).xadd.callCount).to.equal(2);
  });

  it('each stream uses its own isolated pipeline', async () => {
    const fakeProducer = createFakeRedis();
    const pipes: any[] = [];
    fakeProducer.multi.callsFake(() => {
      const p = fakeProducer.pipeline();
      pipes.push(p);
      return p;
    });

    const rs = new TestRedisStreams(fakeProducer);
    const streamA = rs.group('g').stream('stream-a');
    const streamB = rs.group('g').stream('stream-b');

    streamA.produceMany(makeEvent('a'));
    streamB.produceMany(makeEvent('b'));

    expect(pipes.length).to.equal(2);
    expect(pipes[0]).to.not.equal(pipes[1]);
  });
});

// ── handle() / event dispatch ─────────────────────────────────────────────────

describe('RedisStreams - handle() and event dispatch', () => {
  it('dispatches to the specific named handler', async () => {
    const rs = new TestRedisStreams(createFakeRedis());
    const stream = rs.group('g').stream('s');

    let called = false;
    stream.handle('myEvent', async () => { called = true; });

    const ev = { name: 'myEvent', v: '1', data: {}, time: 1 };
    await (rs.capturedConsumer as any).processMessage('id-1', ['myEvent', JSON.stringify(ev)]);
    expect(called).to.be.true;
  });

  it('falls back to the "*" wildcard handler when no specific handler matches', async () => {
    const rs = new TestRedisStreams(createFakeRedis());
    const stream = rs.group('g').stream('s');

    let wildcardCalled = false;
    stream.handle('*', async () => { wildcardCalled = true; });

    const ev = { name: 'unknownEvent', v: '1', data: {}, time: 1 };
    await (rs.capturedConsumer as any).processMessage('id-1', ['unknownEvent', JSON.stringify(ev)]);
    expect(wildcardCalled).to.be.true;
  });

  it('returns undefined silently when no handler matches', async () => {
    const rs = new TestRedisStreams(createFakeRedis());
    rs.group('g').stream('s'); // register no handlers

    const ev = { name: 'unhandled', v: '1', data: {}, time: 1 };
    const result = await (rs.capturedConsumer as any).processMessage('id-1', ['unhandled', JSON.stringify(ev)]);
    expect(result).to.be.undefined;
  });

  it('warns once per event name when a message has no handler', async () => {
    const { logger, warns } = captureLogger();
    const rs = new TestRedisStreams(createFakeRedis(), [], { redis: { host: 'h', port: 1 }, logger });
    rs.group('g').stream('s');
    const msg = (name: string) => [name, JSON.stringify({ name, v: '1', data: {}, time: 1 })];
    await (rs.capturedConsumer as any).processMessage('1', msg('a'));
    await (rs.capturedConsumer as any).processMessage('2', msg('a'));
    await (rs.capturedConsumer as any).processMessage('3', msg('b'));
    expect(warns.length).to.equal(2);
    expect(warns[0]).to.include("No handler for event 'a' on stream 's' (group 'g')");
    expect(warns[1]).to.include("'b'");
  });

  it('warns when a handler for the same event is replaced', () => {
    const { logger, warns } = captureLogger();
    const rs = new TestRedisStreams(createFakeRedis(), [], { redis: { host: 'h', port: 1 }, logger });
    const stream = rs.group('g').stream('s');
    stream.handle('a', async () => undefined);
    expect(warns).to.be.empty;
    stream.handle('a', async () => undefined);
    expect(warns[0]).to.include("Handler for event 'a' on stream 's' replaced");
  });

  it('warns when stream() is called again with a config, which is ignored', () => {
    const { logger, warns } = captureLogger();
    const rs = new TestRedisStreams(createFakeRedis(), [], { redis: { host: 'h', port: 1 }, logger });
    rs.group('g').stream('s', { batchSize: 10 });
    rs.group('g').stream('s');
    expect(warns).to.be.empty;
    rs.group('g').stream('s', { batchSize: 50 });
    expect(warns[0]).to.include("Stream 's' of group 'g' already exists");
  });
});

// ── consumerName / close() ────────────────────────────────────────────────────

describe('RedisStreams - consumerName and close()', () => {
  it('uses consumerName as the consumer name in the group, defaulting to peerName', () => {
    const named = new TestRedisStreams(createFakeRedis(), [], { redis: { host: 'h', port: 1 }, consumerName: 'pod-7' });
    expect(named.buildConsumerConfigsPublic('s', 'g').peerName).to.equal('pod-7');
    const plain = new TestRedisStreams(createFakeRedis(), [], { redis: { host: 'h', port: 1 } });
    expect(plain.buildConsumerConfigsPublic('s', 'g').peerName).to.equal('test-peer');
  });

  it('stops every consumer, then disconnects consumer, subscriber and producer connections', async () => {
    const producer = createFakeRedis();
    const c1 = createFakeRedis();
    const c2 = createFakeRedis();
    const sub = createFakeRedis();
    const rs = new TestRedisStreams(producer, [c1, c2, sub]);
    const s1 = rs.group('g').stream('s1');
    rs.group('g').stream('s2');
    const disposed: string[] = [];
    (rs as any).consumers.forEach(({ consumer }: any, i: number) => {
      consumer.dispose = async () => {
        expect([c1, c2][i].disconnect.called).to.be.false; // stopped before its connection is closed
        disposed.push(`c${i + 1}`);
      };
    });
    await (s1.produce({ name: 'p', v: '1', data: {}, time: 1, wait: { source: 'x' } }) as any)
      .wait(1).catch(() => undefined); // creates the shared subscriber
    (rs as any)._producerRedis = producer;

    await rs.close();

    expect(disposed).to.deep.equal(['c1', 'c2']);
    expect(c1.disconnect.calledOnce && c2.disconnect.calledOnce).to.be.true;
    expect(sub.disconnect.calledOnce).to.be.true;
    expect(producer.disconnect.calledOnce).to.be.true;
    expect((rs as any).consumers).to.be.empty;
  });

  it('is safe to call when nothing was created', async () => {
    const rs = new TestRedisStreams(createFakeRedis());
    await rs.close();
  });
});

// ── consume() / continue() ────────────────────────────────────────────────────

describe('RedisStreams - consume() and continue()', () => {
  it('initializes the consumer group and returns stop/continue handles', async () => {
    const fakeConsumer = createFakeRedis();
    const rs = new TestRedisStreams(createFakeRedis(), [fakeConsumer]);
    const stream = rs.group('g').stream('s');

    let unblock!: () => void;
    fakeConsumer.xpending.resolves([]);
    fakeConsumer.xreadgroup.callsFake(async () => {
      await new Promise<void>(r => { unblock = r; });
      return null;
    });

    const { stop, continue: cont } = await stream.consume();
    expect(fakeConsumer.xgroup.calledOnce).to.be.true;
    expect(stop).to.be.a('function');
    expect(cont).to.be.a('function');

    // let the (fire-and-forget) start() reach the blocked xreadgroup call and assign `unblock`
    await new Promise(r => setTimeout(r, 0));

    // stop() now waits for the in-flight (blocked) read to finish before resolving
    const stopping = stop();
    unblock();
    await stopping;

    // the consumer is not deleted on stop: DELCONSUMER would discard its pending (to be retried) messages
    expect(fakeConsumer.xgroup.calledWith('DELCONSUMER')).to.be.false;
  });

  it('continue() calls start() again on the consumer', async () => {
    const fakeConsumer = createFakeRedis();
    const rs = new TestRedisStreams(createFakeRedis(), [fakeConsumer]);
    const stream = rs.group('g').stream('s');

    let unblock!: () => void;
    fakeConsumer.xpending.resolves([]);
    fakeConsumer.xreadgroup.callsFake(async () => {
      await new Promise<void>(r => { unblock = r; });
      return null;
    });

    const { stop, continue: cont } = await stream.consume();
    // let the (fire-and-forget) start() reach the blocked xreadgroup call and assign `unblock`
    await new Promise(r => setTimeout(r, 0));
    const stopping = stop();
    unblock();
    await stopping;
    // continue() after stop() resumes reading (it used to be a no-op: the stopped flag was never reset)
    const readsBefore = fakeConsumer.xreadgroup.callCount;
    cont();
    await new Promise(r => setTimeout(r, 0));
    expect(fakeConsumer.xreadgroup.callCount).to.be.greaterThan(readsBefore);
    const createCalls = fakeConsumer.xgroup.getCalls().filter((c: any) => c.args[0] === 'CREATE');
    expect(createCalls.length).to.equal(1); // only one init
    const stopping2 = stop();
    unblock();
    await stopping2;
  });
});

// ── with() ────────────────────────────────────────────────────────────────────

describe('RedisStreams - with()', () => {
  it('wraps event factories to call stream.produce', async () => {
    const fakeProducer = createFakeRedis();
    const fakePipe = fakeProducer.pipeline();
    fakeProducer.pipeline.callsFake(() => fakePipe);

    const rs = new TestRedisStreams(fakeProducer);
    const stream = rs.group('g').stream('s').with({
      ping: (msg: string) => makeEvent('ping', { msg }),
    });

    await (stream as any).ping('hello');
    expect((fakePipe as any).exec.calledOnce).to.be.true;
  });
});

// ── doProduce() edge cases ────────────────────────────────────────────────────

describe('RedisStreams - doProduce()', () => {
  it('returns the pipeline unchanged when events array is empty', async () => {
    const fakeProducer = createFakeRedis();
    const fakePipe = fakeProducer.pipeline();
    fakeProducer.pipeline.callsFake(() => fakePipe);

    const rs = new TestRedisStreams(fakeProducer);
    const stream = rs.group('g').stream('s');
    // produceMany with no events — calls doProduce with empty list
    await stream.produceMany().flush();
    expect((fakePipe as any).xadd.called).to.be.false;
  });

  it('calls xadd without MAXLEN when maxLen is undefined', () => {
    const fakeProducer = createFakeRedis();
    const rs = new TestRedisStreams(fakeProducer);
    const stream = rs.group('g').stream('s', { maxLen: undefined as any });
    const fakePipe = fakeProducer.pipeline();
    fakeProducer.pipeline.callsFake(() => fakePipe);
    (rs as any).doProduce(fakePipe, 'my-stream', undefined, makeEvent('e'));
    const xaddArgs = (fakePipe as any).xadd.firstCall.args;
    expect(xaddArgs[0]).to.equal('my-stream');
    expect(xaddArgs[1]).to.equal('*');
  });

  it('calls xadd with MAXLEN ~ when maxLen is a number', () => {
    const fakeProducer = createFakeRedis();
    const rs = new TestRedisStreams(fakeProducer);
    const fakePipe = fakeProducer.pipeline();
    fakeProducer.pipeline.callsFake(() => fakePipe);
    (rs as any).doProduce(fakePipe, 'my-stream', 5000, makeEvent('e'));
    const xaddArgs = (fakePipe as any).xadd.firstCall.args;
    expect(xaddArgs[1]).to.equal('MAXLEN');
    expect(xaddArgs[2]).to.equal('~');
    expect(xaddArgs[3]).to.equal('5000');
  });
});

// ── deadLetters handler ───────────────────────────────────────────────────────

describe('RedisStreams - buildConsumerConfigs deadLetters.handler', () => {
  it('publishes dead-letter events to the configured stream via the producer pipeline', async () => {
    const fakeProducer = createFakeRedis();
    const fakePipe = fakeProducer.pipeline();
    fakeProducer.pipeline.callsFake(() => fakePipe);

    const rs = new TestRedisStreams(fakeProducer, [], {
      redis: { host: 'h', port: 1 },
      deadLetters: { stream: 'dead-letters', maxRetries: 3, maxSize: 1000 },
    });

    const configs = rs.buildConsumerConfigsPublic('s', 'g');
    await configs.deadLetters!.handler({ name: 'deadMessage', v: '1', data: {} as any, time: 1 });

    expect((fakePipe as any).exec.calledOnce).to.be.true;
    expect((fakePipe as any).xadd.calledOnce).to.be.true;
    // xadd was called for the dead-letters stream
    const xaddArgs = (fakePipe as any).xadd.firstCall.args;
    expect(xaddArgs[0]).to.equal('dead-letters');
  });
});
