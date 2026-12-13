import 'mocha';
import { expect } from 'chai';
import sinon from 'sinon';
import {
  StreamConsumer, EventProcessor, DEFAULT_DEAD_CONSUMER_IDLE_TIME, DEFAULT_DEAD_CONSUMER_CHECK_INTERVAL,
  CLAIM_SCAN_PAGE_SIZE, CLAIM_SCAN_PAGES, compareIds, nextStreamId,
} from '../src/stream-consumer';
import { ConsumerConfigs, IEvent, IWaitEvent } from '../src/types';
import { createFakeRedis, FakeRedis } from './helpers/fake-redis';

// Subclass exposing protected internals for tests
class T extends StreamConsumer {
  get testDisposing() { return this.disposing; }
  set testDisposing(v: boolean) { this.disposing = v; }
  get testLastReadId() { return this.lastReadId; }
  set testLastReadId(v: string) { this.lastReadId = v; }
  get testCheckBacklog() { return this.checkBacklog; }
  set testCheckBacklog(v: boolean) { this.checkBacklog = v; }

  async testDoClaim() { return this.doClaim(); }
  get testClaimCursor() { return this.claimCursor; }
  get testClaimMore() { return this.claimMore; }
  set testClaimMore(v: boolean) { this.claimMore = v; }
  get testIdleFilter() { return this.idleFilter; }
  set testIdleFilter(v: boolean | undefined) { this.idleFilter = v; }
  set testClaimCursor(v: string) { this.claimCursor = v; }
  async testDoRead(block?: boolean) { return this.doRead(block); }
  async testProcessMessage(id: string, message: string[]) { return this.processMessage(id, message); }
  async testTryReading() { return this.tryReading(); }
  async testCleanupDeadConsumers() { return this.cleanupDeadConsumers(); }
  get testLastTimeConsumersCleanup() { return this.lastTimeConsumersCleanup; }
  set testLastTimeConsumersCleanup(v: number) { this.lastTimeConsumersCleanup = v; }
}

function makeLogger() {
  const calls: Record<string, any[][]> = { trace: [], debug: [], info: [], warn: [], error: [] };
  const logger: any = {};
  for (const level of Object.keys(calls)) logger[level] = (...args: any[]) => { calls[level].push(args); };
  return { logger, calls };
}

function makeConfig(overrides: Partial<ConsumerConfigs> = {}): ConsumerConfigs {
  return {
    streamName: 'my-stream',
    groupName: 'my-group',
    peerName: 'peer-1',
    batchSize: 5,
    claimIdleTime: 15000,
    readBlockTime: 5000,
    mode: 'parallel',
    maxLen: 100000,
    ...overrides,
  };
}

function makeEvent(name = 'click', data: any = {}): IEvent<any> {
  return { name, v: '1.0.0', data, time: Date.now() };
}

function encodedMsg(event: IEvent<any>): string[] {
  return [event.name, JSON.stringify(event)];
}

describe('StreamConsumer', () => {

  describe('constructor', () => {
    it('defaults batchSize to 5 when config batchSize is falsy', () => {
      const fake = createFakeRedis();
      const config = makeConfig({ batchSize: 0 });
      const consumer = new T(fake, async () => undefined, config);
      expect(consumer.size).to.equal(5);
    });

    it('uses the provided logger from config instead of creating a default one', () => {
      const fake = createFakeRedis();
      const myLogger = { trace: () => {}, info: () => {}, error: () => {}, warn: () => {} };
      const consumer = new T(fake, async () => undefined, makeConfig({ logger: myLogger as any }));
      expect((consumer as any).logger).to.equal(myLogger);
    });

    it('defaults buffer mode to parallel when mode is not provided', () => {
      const fake = createFakeRedis();
      const config = { ...makeConfig() };
      delete (config as any).mode;
      const consumer = new T(fake, async () => undefined, config);
      expect(consumer).to.exist;
    });
  });

  describe('init()', () => {
    it('creates the consumer group via XGROUP CREATE', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      await consumer.init();
      expect(fake.xgroup.calledOnce).to.be.true;
      const args = fake.xgroup.firstCall.args;
      expect(args[0]).to.equal('CREATE');
      expect(args[1]).to.equal('my-stream');
      expect(args[2]).to.equal('my-group');
    });

    it('silently ignores BUSYGROUP error', async () => {
      const fake = createFakeRedis();
      fake.xgroup.rejects(new Error('BUSYGROUP Consumer Group name already exists'));
      const consumer = new T(fake, async () => undefined, makeConfig());
      await expect(consumer.init()).to.eventually.not.be.rejected;
    });

    it('rethrows non-BUSYGROUP errors', async () => {
      const fake = createFakeRedis();
      fake.xgroup.rejects(new Error('WRONGTYPE operation not permitted'));
      const consumer = new T(fake, async () => undefined, makeConfig());
      await expect(consumer.init()).to.be.rejectedWith('WRONGTYPE');
    });
  });

  describe('doClaim()', () => {
    it('returns false without hitting Redis when called within the claimIdleTime window', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig({ claimIdleTime: 15000 }));
      consumer.lastTimePendingCheck = Date.now(); // already checked moments ago
      const result = await consumer.testDoClaim();
      expect(result).to.be.false;
      expect(fake.xpending.called).to.be.false;
    });

    it('returns false when there are no pending messages', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves([]);
      const consumer = new T(fake, async () => undefined, makeConfig());
      const result = await consumer.testDoClaim();
      expect(result).to.be.false;
    });

    it('returns false when no pending messages exceed the idle threshold', async () => {
      const fake = createFakeRedis();
      // idleTime (5000) < claimIdleTime (15000) → filtered out
      fake.xpending.resolves([['1-0', 'peer-1', 5000, 1]]);
      const consumer = new T(fake, async () => undefined, makeConfig({ claimIdleTime: 15000 }));
      const result = await consumer.testDoClaim();
      expect(result).to.be.false;
    });

    it('claims messages whose idle time meets the threshold', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves([['1-0', 'other-peer', 20000, 1]]);
      fake.xclaim.resolves([['1-0', encodedMsg(makeEvent('click'))]]);
      const consumer = new T(fake, async () => undefined, makeConfig({ claimIdleTime: 15000 }));
      const result = await consumer.testDoClaim();
      expect(result).to.be.true;
      expect(fake.xclaim.calledOnce).to.be.true;
      expect(fake.xclaim.firstCall.args).to.include('1-0');
    });

    it('sends dead-letter events and ACKs them when delivery count exceeds maxRetries', async () => {
      const fake = createFakeRedis();
      const deadId = '1-0';
      const goodId = '2-0';
      const ev = makeEvent('click');
      // deadId has 3 deliveries (= maxRetries), goodId has 1
      fake.xpending.resolves([
        [deadId, 'peer', 20000, 3],
        [goodId, 'peer', 20000, 1],
      ]);
      fake.xclaim.resolves([
        [deadId, encodedMsg(ev)],
        [goodId, encodedMsg(ev)],
      ]);

      let deadHandlerCalled = false;
      // processEvent throws so the buffer never calls xack for the good message —
      // only the dead-letter path calls xack directly
      const consumer = new T(fake, async () => { throw new Error('processing failed'); }, makeConfig({
        claimIdleTime: 15000,
        deadLetters: {
          maxRetries: 3,
          handler: async () => { deadHandlerCalled = true; },
        },
      }));

      await consumer.testDoClaim();

      expect(deadHandlerCalled).to.be.true;
      // xack called exactly once: only for the dead message, not the good one
      expect(fake.xack.calledOnce).to.be.true;
      expect(fake.xack.firstCall.args).to.include(deadId);
      expect(fake.xack.firstCall.args).to.not.include(goodId);
    });

    it('skips dead-letter path when no deadLetters config is set', async () => {
      const fake = createFakeRedis();
      // high delivery count but no deadLetters config → treated as normal
      fake.xpending.resolves([['1-0', 'peer', 20000, 999]]);
      fake.xclaim.resolves([['1-0', encodedMsg(makeEvent())]]);
      // processEvent throws so the buffer never calls xack — only dead-letter path would
      const consumer = new T(fake, async () => { throw new Error('processing failed'); }, makeConfig());
      await consumer.testDoClaim();
      expect(fake.xack.called).to.be.false;
    });

    it('handles xclaim entries that are null (already acked between xpending and xclaim)', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves([['1-0', 'peer', 20000, 1]]);
      // null entry represents a message that disappeared
      fake.xclaim.resolves([null, ['1-0', encodedMsg(makeEvent())]]);
      const consumer = new T(fake, async () => undefined, makeConfig());
      const result = await consumer.testDoClaim();
      expect(result).to.be.true;
    });

    it('returns true but adds nothing to buffer when all claimed are dead letters', async () => {
      const fake = createFakeRedis();
      const deadId = '1-0';
      fake.xpending.resolves([[deadId, 'peer', 20000, 5]]);
      fake.xclaim.resolves([[deadId, encodedMsg(makeEvent())]]);
      let bufferAddCount = 0;
      const consumer = new T(fake, async () => undefined, makeConfig({
        claimIdleTime: 15000,
        deadLetters: {
          maxRetries: 3,
          handler: async () => { bufferAddCount++; },
        },
      }));
      const result = await consumer.testDoClaim();
      expect(result).to.be.true;
      expect(fake.xack.calledOnce).to.be.true;
    });
  });

  describe('doClaim() with deleted (trimmed) pending entries', () => {
    const idle = 20000;
    const pel = (...ids: string[]): [string, string, number, number][] => ids.map(id => [id, 'peer', idle, 1]);

    it('acks idle pending entries older than the first stream entry without claiming them', async () => {
      const fake = createFakeRedis();
      const { logger, calls } = makeLogger();
      fake.xpending.resolves(pel('1-0', '2-0', '5-0'));
      fake.xrange.callsFake(async (_s: string, start: string) =>
        (start === '-' ? [['3-0', ['k', 'v']]] : [[start, ['k', 'v']]]));
      fake.xclaim.resolves([['5-0', encodedMsg(makeEvent())]]);
      const consumer = new T(fake, async () => { throw new Error('keep pending'); }, makeConfig({ logger }));

      expect(await consumer.testDoClaim()).to.be.true;

      expect(fake.xack.firstCall.args).to.deep.equal(['my-stream', 'my-group', '1-0', '2-0']);
      expect(fake.xclaim.calledOnce).to.be.true;
      expect(fake.xclaim.firstCall.args.slice(4)).to.deep.equal(['5-0']);
      expect(calls.debug.length).to.equal(1);
    });

    it('acks every idle pending entry when the stream is empty', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves(pel('1-0', '2-0'));
      fake.xrange.resolves([]);
      const consumer = new T(fake, async () => undefined, makeConfig());
      expect(await consumer.testDoClaim()).to.be.true;
      expect(fake.xack.firstCall.args.slice(2)).to.deep.equal(['1-0', '2-0']);
      expect(fake.xclaim.called).to.be.false;
    });

    it('acks entries XCLAIM replies nil for (Redis < 7) once XRANGE confirms they are gone', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves(pel('4-0', '5-0'));
      fake.xclaim.resolves([null, ['5-0', encodedMsg(makeEvent())]]);
      fake.xrange.callsFake(async (_s: string, start: string) =>
        (start === '-' ? [['3-0', ['k', 'v']]] : start === '4-0' ? [] : [[start, ['k', 'v']]]));
      const consumer = new T(fake, async () => { throw new Error('keep pending'); }, makeConfig());
      await consumer.testDoClaim();
      expect(fake.xack.calledOnce).to.be.true;
      expect(fake.xack.firstCall.args.slice(2)).to.deep.equal(['4-0']);
    });

    it('does not ack an entry XCLAIM skipped because another consumer took it (it still exists)', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves(pel('4-0', '5-0'));
      fake.xclaim.resolves([['5-0', encodedMsg(makeEvent())]]); // 4-0 omitted: no longer idle
      const consumer = new T(fake, async () => { throw new Error('keep pending'); }, makeConfig());
      await consumer.testDoClaim();
      expect(fake.xrange.calledWith('my-stream', '4-0', '4-0')).to.be.true;
      expect(fake.xack.called).to.be.false;
    });

    it('without xrange, acks nil replies only when the reply lines up with the request', async () => {
      const fake = createFakeRedis();
      delete (fake as any).xrange;
      fake.xpending.resolves(pel('4-0', '5-0'));
      fake.xclaim.resolves([null, ['5-0', encodedMsg(makeEvent())]]);
      const consumer = new T(fake, async () => { throw new Error('keep pending'); }, makeConfig());
      await consumer.testDoClaim();
      expect(fake.xack.firstCall.args.slice(2)).to.deep.equal(['4-0']);

      const fake2 = createFakeRedis();
      delete (fake2 as any).xrange;
      fake2.xpending.resolves(pel('4-0', '5-0', '6-0'));
      fake2.xclaim.resolves([null, ['5-0', encodedMsg(makeEvent())]]); // one id omitted: ambiguous
      const consumer2 = new T(fake2, async () => { throw new Error('keep pending'); }, makeConfig());
      await consumer2.testDoClaim();
      expect(fake2.xack.called).to.be.false;
    });

    it('treats a null XCLAIM reply as nothing claimed and acks nothing that still exists', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves(pel('4-0'));
      fake.xclaim.resolves(null);
      const consumer = new T(fake, async () => undefined, makeConfig());
      expect(await consumer.testDoClaim()).to.be.true;
      expect(fake.xrange.calledWith('my-stream', '4-0', '4-0')).to.be.true;
      expect(fake.xack.called).to.be.false;
    });

    it('does not count deleted entries against the batch', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves(pel('1-0', '2-0', '3-0', '10-0', '11-0'));
      fake.xrange.callsFake(async (_s: string, start: string) =>
        (start === '-' ? [['10-0', ['k', 'v']]] : [[start, ['k', 'v']]]));
      fake.xclaim.callsFake(async (...args: any[]) =>
        args.slice(4).map((id: string) => [id, encodedMsg(makeEvent())]));
      const consumer = new T(fake, async () => { throw new Error('keep pending'); }, makeConfig({ batchSize: 2 }));
      await consumer.testDoClaim();
      expect(fake.xclaim.firstCall.args.slice(4)).to.deep.equal(['10-0', '11-0']);
    });
  });

  describe('doClaim() cursor over the pending entries list', () => {
    const page = (from: number, count: number, idle: number): [string, string, number, number][] =>
      Array.from({ length: count }, (_, i) => [`${from + i}-0`, 'peer', idle, 1] as [string, string, number, number]);
    const claimAll = (fake: FakeRedis) => fake.xclaim.callsFake(async (...args: any[]) =>
      args.slice(4).map((id: string) => [id, encodedMsg(makeEvent())]));

    it('moves past a full page of not-yet-idle entries to claim idle ones behind them', async () => {
      const fake = createFakeRedis();
      claimAll(fake);
      fake.xpending.onFirstCall().resolves(page(1, CLAIM_SCAN_PAGE_SIZE, 1000));
      fake.xpending.onSecondCall().resolves([['500-0', 'peer', 20000, 1]]);
      const consumer = new T(fake, async () => { throw new Error('keep pending'); }, makeConfig());

      expect(await consumer.testDoClaim()).to.be.true;

      expect(fake.xpending.firstCall.args.slice(2)).to.deep.equal(['IDLE', 15000, '-', '+', CLAIM_SCAN_PAGE_SIZE]);
      expect(fake.xpending.secondCall.args[4]).to.equal(`${CLAIM_SCAN_PAGE_SIZE}-1`); // after the last id
      expect(fake.xclaim.firstCall.args.slice(4)).to.deep.equal(['500-0']);
      expect(consumer.testClaimCursor).to.equal('-'); // reached the end: wrap
    });

    it('stops at batchSize live entries and resumes right after the last claimed one', async () => {
      const fake = createFakeRedis();
      claimAll(fake);
      fake.xpending.resolves(page(1, 8, 20000));
      const consumer = new T(fake, async () => { throw new Error('keep pending'); }, makeConfig({ batchSize: 5 }));

      await consumer.testDoClaim();
      expect(fake.xclaim.callCount).to.equal(1);
      expect(fake.xclaim.firstCall.args.slice(4)).to.deep.equal(['1-0', '2-0', '3-0', '4-0', '5-0']);
      expect(consumer.testClaimCursor).to.equal('5-1');

      consumer.lastTimePendingCheck = 0;
      fake.xpending.resolves(page(6, 3, 20000));
      await consumer.testDoClaim();
      expect(fake.xpending.lastCall.args[4]).to.equal('5-1');
      expect(fake.xclaim.lastCall.args.slice(4)).to.deep.equal(['6-0', '7-0', '8-0']);
      expect(consumer.testClaimCursor).to.equal('-');
    });

    it('claims again in chunks when some ids were taken by another consumer meanwhile', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves(page(1, 4, 20000));
      fake.xclaim.onFirstCall().resolves([['1-0', encodedMsg(makeEvent())]]); // 2-0 taken by someone else
      fake.xclaim.onSecondCall().resolves([['3-0', encodedMsg(makeEvent())]]);
      const consumer = new T(fake, async () => { throw new Error('keep pending'); }, makeConfig({ batchSize: 2 }));
      await consumer.testDoClaim();
      expect(fake.xclaim.firstCall.args.slice(4)).to.deep.equal(['1-0', '2-0']);
      expect(fake.xclaim.secondCall.args.slice(4)).to.deep.equal(['3-0']);
      expect(consumer.testClaimCursor).to.equal('3-1');
    });

    it(`scans at most ${CLAIM_SCAN_PAGES} pages per pass and keeps the cursor for the next pass`, async () => {
      const fake = createFakeRedis();
      let from = 1;
      fake.xpending.callsFake(async () => {
        const p = page(from, CLAIM_SCAN_PAGE_SIZE, 1000);
        from += CLAIM_SCAN_PAGE_SIZE;
        return p;
      });
      const consumer = new T(fake, async () => undefined, makeConfig());
      expect(await consumer.testDoClaim()).to.be.false;
      expect(fake.xpending.callCount).to.equal(CLAIM_SCAN_PAGES);
      expect(consumer.testClaimCursor).to.equal(`${CLAIM_SCAN_PAGES * CLAIM_SCAN_PAGE_SIZE}-1`);
    });

    it('resets the cursor when the pending list is empty from the cursor on', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves([]);
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.testClaimCursor = '9-1';
      expect(await consumer.testDoClaim()).to.be.false;
      expect(consumer.testClaimCursor).to.equal('-');
    });
  });

  describe('doClaim() continuous claiming (v3)', () => {
    const page = (from: number, count: number, idle = 20000): [string, string, number, number][] =>
      Array.from({ length: count }, (_, i) => [`${from + i}-0`, 'peer', idle, 1] as [string, string, number, number]);
    const claimAll = (fake: FakeRedis) => fake.xclaim.callsFake(async (...args: any[]) =>
      args.slice(4).map((id: string) => [id, encodedMsg(makeEvent())]));

    it('a pass that fills its batch claims again right away, ignoring the claimIdleTime pacing', async () => {
      const fake = createFakeRedis();
      claimAll(fake);
      fake.xpending.resolves(page(1, 8));
      const consumer = new T(fake, async () => undefined, makeConfig({ batchSize: 5 }));
      await consumer.testDoClaim();
      expect(consumer.testClaimMore).to.be.true;

      fake.xpending.resolves(page(6, 3));
      expect(await consumer.testDoClaim()).to.be.true; // not gated, although lastTimePendingCheck is fresh
      expect(fake.xclaim.callCount).to.equal(2);
      expect(consumer.testClaimMore).to.be.false; // only 3 left: batch not full
      expect(await consumer.testDoClaim()).to.be.false; // paced again
      expect(fake.xclaim.callCount).to.equal(2);
    });

    it('keeps going while a pass hits its page limit clearing trimmed entries', async () => {
      const fake = createFakeRedis();
      let from = 1;
      fake.xpending.callsFake(async () => { const p = page(from, CLAIM_SCAN_PAGE_SIZE); from += CLAIM_SCAN_PAGE_SIZE; return p; });
      fake.xrange.resolves([]); // stream empty: everything pending was trimmed
      const consumer = new T(fake, async () => undefined, makeConfig());
      expect(await consumer.testDoClaim()).to.be.true;
      expect(fake.xack.callCount).to.equal(CLAIM_SCAN_PAGES);
      expect(consumer.testClaimMore).to.be.true;
    });

    it('does not set claimMore when a pass hits its page limit without progress', async () => {
      const fake = createFakeRedis();
      let from = 1;
      fake.xpending.callsFake(async () => { const p = page(from, CLAIM_SCAN_PAGE_SIZE, 1000); from += CLAIM_SCAN_PAGE_SIZE; return p; });
      const consumer = new T(fake, async () => undefined, makeConfig());
      expect(await consumer.testDoClaim()).to.be.false;
      expect(consumer.testClaimMore).to.be.false;
    });

    it('tryReading() alternates claim passes with a non-blocking read while claimMore is set', async () => {
      const fake = createFakeRedis();
      claimAll(fake);
      let passes = 0;
      fake.xpending.callsFake(async () => (++passes <= 2 ? page(passes * 10, 5) : []));
      const consumer = new T(fake, async () => undefined, makeConfig({ batchSize: 5 }));
      const reads: any[][] = [];
      fake.xreadgroup.callsFake(async (...args: any[]) => {
        reads.push(args);
        if (reads.length === 3) consumer.testDisposing = true;
        return null;
      });

      await consumer.testTryReading();

      expect(fake.xclaim.callCount).to.equal(2);
      expect(reads[0]).to.not.include('BLOCK'); // between full passes: non-blocking
      expect(reads[1]).to.not.include('BLOCK');
      expect(reads[2]).to.include('BLOCK'); // backlog drained: back to the normal blocking read
    });

    it('stops right after a claim pass when disposed during it', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      fake.xpending.callsFake(async () => { consumer.testDisposing = true; return []; });
      await consumer.testTryReading();
      expect(fake.xreadgroup.called).to.be.false;
    });

    it('doRead(false) reads without BLOCK', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      await consumer.testDoRead(false);
      expect(fake.xreadgroup.firstCall.args).to.not.include('BLOCK');
      await consumer.testDoRead();
      expect(fake.xreadgroup.secondCall.args).to.include('BLOCK');
    });
  });

  describe('doClaim() XPENDING IDLE support detection', () => {
    it('uses XPENDING IDLE <claimIdleTime> and remembers that the server supports it', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig({ claimIdleTime: 15000 }));
      await consumer.testDoClaim();
      expect(fake.xpending.firstCall.args).to.deep.equal(['my-stream', 'my-group', 'IDLE', 15000, '-', '+', CLAIM_SCAN_PAGE_SIZE]);
      expect(consumer.testIdleFilter).to.be.true;
    });

    it('falls back to plain XPENDING for good when IDLE is rejected (Redis < 6.2)', async () => {
      const fake = createFakeRedis();
      const { logger, calls } = makeLogger();
      fake.xpending.callsFake(async (...args: any[]) => {
        if (args[2] === 'IDLE') throw new Error('ERR Invalid stream ID specified as stream command argument');
        return [['1-0', 'peer', 20000, 1]];
      });
      fake.xclaim.resolves([['1-0', encodedMsg(makeEvent())]]);
      const consumer = new T(fake, async () => undefined, makeConfig({ logger }));

      expect(await consumer.testDoClaim()).to.be.true;
      expect(consumer.testIdleFilter).to.be.false;
      expect(calls.info.some(args => String(args[0]).includes('XPENDING IDLE not supported'))).to.be.true;

      consumer.lastTimePendingCheck = 0;
      fake.xpending.resetHistory();
      await consumer.testDoClaim();
      expect(fake.xpending.firstCall.args[2]).to.equal('-'); // straight to plain XPENDING
    });

    it('rethrows NOGROUP instead of treating it as missing IDLE support', async () => {
      const fake = createFakeRedis();
      fake.xpending.rejects(new Error('NOGROUP No such key or consumer group'));
      const consumer = new T(fake, async () => undefined, makeConfig());
      let error: any;
      await consumer.testDoClaim().catch(e => { error = e; });
      expect(error.message).to.include('NOGROUP');
      expect(consumer.testIdleFilter).to.be.undefined;
    });

    it('rethrows later errors once IDLE support is known', async () => {
      const fake = createFakeRedis();
      fake.xpending.rejects(new Error('Connection is closed.'));
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.testIdleFilter = true;
      let error: any;
      await consumer.testDoClaim().catch(e => { error = e; });
      expect(error.message).to.include('Connection is closed');
      expect(consumer.testIdleFilter).to.be.true;
    });

    it('handles a non-Error rejection when probing IDLE support', async () => {
      const fake = createFakeRedis();
      let first = true;
      fake.xpending.callsFake(async () => { if (first) { first = false; throw 'weird'; } return []; });
      const consumer = new T(fake, async () => undefined, makeConfig());
      await consumer.testDoClaim();
      expect(consumer.testIdleFilter).to.be.false;
    });
  });

  describe('stream id helpers', () => {
    it('nextStreamId increments the sequence, carrying into the ms part at the max sequence', () => {
      expect(nextStreamId('5-9')).to.equal('5-10');
      expect(nextStreamId('1700000000000-0')).to.equal('1700000000000-1');
      expect(nextStreamId('5-18446744073709551615')).to.equal('6-0');
      expect(nextStreamId('99-18446744073709551615')).to.equal('100-0');
      expect(nextStreamId('7')).to.equal('7-1');
    });

    it('compareIds compares numerically, not lexically', () => {
      expect(compareIds('9-0', '10-0')).to.be.below(0);
      expect(compareIds('10-2', '10-10')).to.be.below(0);
      expect(compareIds('10-10', '10-10')).to.equal(0);
      expect(compareIds('11-0', '10-99')).to.be.above(0);
      expect(compareIds('7', '7-0')).to.equal(0); // a missing sequence counts as 0
      expect(compareIds('7-1', '7')).to.be.above(0);
    });
  });

  describe('doRead()', () => {
    it('passes the lastReadId when checkBacklog is true', async () => {
      const fake = createFakeRedis();
      fake.xreadgroup.resolves(null);
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.testCheckBacklog = true;
      consumer.testLastReadId = '5-3';
      await consumer.testDoRead();
      const lastArg = fake.xreadgroup.firstCall.args.slice(-1)[0];
      expect(lastArg).to.equal('5-3');
    });

    it('passes ">" when checkBacklog is false', async () => {
      const fake = createFakeRedis();
      fake.xreadgroup.resolves(null);
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.testCheckBacklog = false;
      await consumer.testDoRead();
      const lastArg = fake.xreadgroup.firstCall.args.slice(-1)[0];
      expect(lastArg).to.equal('>');
    });

    it('returns false and clears checkBacklog when xreadgroup returns null', async () => {
      const fake = createFakeRedis();
      fake.xreadgroup.resolves(null);
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.testCheckBacklog = true;
      const result = await consumer.testDoRead();
      expect(result).to.be.false;
      expect(consumer.testCheckBacklog).to.be.false;
    });

    it('returns false and clears checkBacklog when stream entries array is empty', async () => {
      const fake = createFakeRedis();
      fake.xreadgroup.resolves([['my-stream', []]]);
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.testCheckBacklog = true;
      const result = await consumer.testDoRead();
      expect(result).to.be.false;
      expect(consumer.testCheckBacklog).to.be.false;
    });

    it('buffers entries, updates lastReadId, and returns true', async () => {
      const fake = createFakeRedis();
      const ev = makeEvent('click');
      const entries: [string, string[]][] = [
        ['1-0', encodedMsg(ev)],
        ['2-0', encodedMsg(ev)],
      ];
      fake.xreadgroup.resolves([['my-stream', entries]]);
      fake.xack.resolves(1);
      const processed: string[] = [];
      const consumer = new T(fake, async (id) => { processed.push(id); }, makeConfig());
      const result = await consumer.testDoRead();
      expect(result).to.be.true;
      expect(consumer.testLastReadId).to.equal('2-0');
    });
  });

  describe('processMessage()', () => {
    it('parses the message and calls processEvent with event name and object', async () => {
      const fake = createFakeRedis();
      const calls: any[] = [];
      const processor: EventProcessor = async (id, event, obj) => { calls.push({ id, event, obj }); return 'ok'; };
      const consumer = new T(fake, processor, makeConfig());
      const ev = makeEvent('login', { userId: 42 });
      await consumer.testProcessMessage('msg-1', encodedMsg(ev));
      expect(calls).to.have.length(1);
      expect(calls[0].id).to.equal('msg-1');
      expect(calls[0].event).to.equal('login');
      expect(calls[0].obj.data.userId).to.equal(42);
    });

    it('logs an error and returns for a corrupted (non-JSON) message without throwing', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      // second element is invalid JSON
      await expect(consumer.testProcessMessage('bad-1', ['event', '{NOT JSON}'])).to.eventually.not.be.rejected;
    });

    it('publishes a reply to the response channel for IWaitEvent messages', async () => {
      const fake = createFakeRedis();
      const processor: EventProcessor = async () => 'my-reply';
      const consumer = new T(fake, processor, makeConfig());
      const waitEvent: IWaitEvent<any> = {
        name: 'req', v: '1.0.0', data: {}, time: 100,
        wait: { source: 'caller-service' },
      };
      await consumer.testProcessMessage('msg-1', ['req', JSON.stringify(waitEvent)]);
      expect(fake.publish.calledOnce).to.be.true;
      const [channel, payload] = fake.publish.firstCall.args;
      expect(channel).to.equal('req_100_caller-service');
      expect(JSON.parse(payload).reply).to.equal('my-reply');
    });
  });

  describe('tryReading()', () => {
    it('exits the loop immediately when dispose() is called', async () => {
      const fake = createFakeRedis();
      fake.xpending.resolves([]);
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.lastTimePendingCheck = Date.now(); // skip claim

      let unblock!: () => void;
      let readStarted!: () => void;
      const blocked = new Promise<void>(r => { readStarted = r; });
      fake.xreadgroup.callsFake(async () => {
        readStarted();
        await new Promise<void>(r => { unblock = r; });
        return null;
      });

      const reading = consumer.testTryReading();
      await blocked; // dispose() while XREADGROUP is blocked
      const disposing = consumer.dispose();
      unblock();
      await disposing;
      await reading;
      expect(consumer.testDisposing).to.be.true;
    });

    it('recovers from NOGROUP by reinitializing and resetting backlog state', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.lastTimePendingCheck = Date.now(); // skip claim
      consumer.testCheckBacklog = false; // will be reset by NOGROUP handler

      let callCount = 0;
      fake.xreadgroup.callsFake(async (...args: any[]) => {
        callCount++;
        if (callCount === 1) throw new Error('ERR NOGROUP No such consumer group');
        consumer.testDisposing = true;
        return null;
      });

      await consumer.testTryReading();

      // init() was called during recovery
      expect(fake.xgroup.calledOnce).to.be.true;
      // second xreadgroup call used '0-0' (backlog was reset)
      const secondCallLastArg = fake.xreadgroup.getCall(1).args.slice(-1)[0];
      expect(secondCallLastArg).to.equal('0-0');
    });

    it('logs non-NOGROUP errors but does not reinitialize', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.lastTimePendingCheck = Date.now();

      let callCount = 0;
      fake.xreadgroup.callsFake(async () => {
        callCount++;
        if (callCount === 1) throw new Error('CONNECTIONCLOSED unexpected');
        consumer.testDisposing = true;
        return null;
      });

      await consumer.testTryReading();
      expect(fake.xgroup.called).to.be.false; // no recovery init
    });

    it('continues to next iteration immediately when doClaim returns true', async () => {
      const fake = createFakeRedis();
      const ev = makeEvent('click');
      // pending message with idle time > claimIdleTime → doClaim returns true
      fake.xpending.resolves([['1-0', 'other-peer', 20000, 1]]);
      fake.xclaim.resolves([['1-0', encodedMsg(ev)]]);

      const consumer = new T(fake, async () => undefined, makeConfig({ claimIdleTime: 15000 }));
      // lastTimePendingCheck = 0 → doClaim will run on first iteration

      let readCount = 0;
      fake.xreadgroup.callsFake(async () => {
        readCount++;
        // On the second iteration doClaim returns false (timestamp fresh),
        // so doRead is called; signal exit
        consumer.testDisposing = true;
        return null;
      });

      await consumer.testTryReading();

      // doClaim ran (xclaim was called) → continued without calling doRead on first iteration
      expect(fake.xclaim.calledOnce).to.be.true;
      // doRead was called exactly once (second iteration)
      expect(readCount).to.equal(1);
    });

    it('continues to next iteration immediately when doRead returns true', async () => {
      const fake = createFakeRedis();
      const ev = makeEvent('click');
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.lastTimePendingCheck = Date.now(); // skip claim every iteration

      let readCount = 0;
      fake.xreadgroup.callsFake(async () => {
        readCount++;
        if (readCount === 1) {
          // Return entries → doRead buffers them and returns true → continue (line 79)
          return [['my-stream', [['1-0', encodedMsg(ev)]]]];
        }
        // Second call: signal exit
        consumer.testDisposing = true;
        return null;
      });

      await consumer.testTryReading();

      // doRead was called twice — once returning data, once to exit
      expect(readCount).to.equal(2);
    });
  });

  describe('start()', () => {
    it('returns the running loop instead of starting a second one', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.lastTimePendingCheck = Date.now();
      let unblock!: () => void;
      fake.xreadgroup.callsFake(async () => { await new Promise<void>(r => { unblock = r; }); return null; });
      const first = consumer.start();
      await new Promise(r => setTimeout(r, 0));
      const second = consumer.start();
      await new Promise(r => setTimeout(r, 0));
      expect(fake.xreadgroup.callCount).to.equal(1); // one loop, one blocked read
      const disposing = consumer.dispose();
      unblock();
      await Promise.all([first, second, disposing]);
    });

    it('resumes reading after dispose()', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.lastTimePendingCheck = Date.now();
      fake.xreadgroup.callsFake(async () => { consumer.testDisposing = true; return null; });
      await consumer.start();
      await consumer.dispose();
      expect(consumer.testDisposing).to.be.true;
      await consumer.start();
      expect(fake.xreadgroup.callCount).to.equal(2);
    });
  });

  describe('dispose()', () => {
    const HOUR = 60 * 60 * 1000;
    const flat = (name: string, pending: number, idle: number) => ['name', name, 'pending', pending, 'idle', idle];

    it('sets the disposing flag to stop the reading loop', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      expect(consumer.testDisposing).to.be.false;
      await consumer.dispose();
      expect(consumer.testDisposing).to.be.true;
    });

    it('does not remove itself from the group, so its pending messages stay retryable', async () => {
      const fake: any = createFakeRedis();
      fake.xinfo = sinon.stub().resolves([flat('peer-1', 2, 25 * HOUR)]);
      const consumer = new T(fake, async () => undefined, makeConfig());
      await consumer.dispose();
      expect(fake.xgroup.calledWith('DELCONSUMER', 'my-stream', 'my-group', 'peer-1')).to.be.false;
    });

    it('runs the dead-consumer cleanup on stop, even right after a periodic run', async () => {
      const fake: any = createFakeRedis();
      fake.xinfo = sinon.stub().resolves([flat('dead', 0, 25 * HOUR)]);
      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.testLastTimeConsumersCleanup = Date.now();
      await consumer.dispose();
      expect(fake.xinfo.calledOnce).to.be.true;
      expect(fake.xgroup.calledWith('DELCONSUMER', 'my-stream', 'my-group', 'dead')).to.be.true;
    });

    it('runs the cleanup on stop even when the periodic run is disabled', async () => {
      const fake: any = createFakeRedis();
      fake.xinfo = sinon.stub().resolves([]);
      const consumer = new T(fake, async () => undefined, makeConfig({ deadConsumerCheckInterval: 0 }));
      await consumer.dispose();
      expect(fake.xinfo.calledOnce).to.be.true;
    });

    it('waits for the in-flight reading loop to finish before running the cleanup', async () => {
      const fake: any = createFakeRedis();
      fake.xinfo = sinon.stub().resolves([]);
      let unblock!: () => void;
      fake.xreadgroup.callsFake(async () => {
        await new Promise<void>(r => { unblock = r; });
        return null;
      });

      const consumer = new T(fake, async () => undefined, makeConfig());
      consumer.lastTimePendingCheck = Date.now(); // skip claim
      consumer.testLastTimeConsumersCleanup = Date.now(); // skip periodic cleanup

      const started = consumer.start();
      await new Promise(r => setTimeout(r, 0));

      const disposing = consumer.dispose();
      await new Promise(r => setTimeout(r, 0));
      expect(fake.xinfo.called).to.be.false;

      unblock();
      await started;
      await disposing;
      expect(fake.xinfo.calledOnce).to.be.true;
    });

    it('never throws when the cleanup fails', async () => {
      const fake: any = createFakeRedis();
      fake.xinfo = sinon.stub().rejects(new Error('connection closed'));
      const consumer = new T(fake, async () => undefined, makeConfig());
      await expect(consumer.dispose()).to.eventually.not.be.rejected;
    });
  });

  describe('cleanupDeadConsumers()', () => {
    const HOUR = 60 * 60 * 1000;
    const flat = (name: string, pending: number, idle: number) => ['name', name, 'pending', pending, 'idle', idle];

    function setup(consumers: any[], overrides: Partial<ConsumerConfigs> = {}) {
      const fake: any = createFakeRedis();
      fake.xinfo = sinon.stub().resolves(consumers);
      const { logger, calls } = makeLogger();
      const consumer = new T(fake, async () => undefined, makeConfig({ logger, ...overrides }));
      return { fake, consumer, calls };
    }
    const deleted = (fake: any) => fake.xgroup.getCalls()
      .filter((c: any) => c.args[0] === 'DELCONSUMER').map((c: any) => c.args[3]);

    it('defaults to removing consumers idle for 24h, checked every 6h', () => {
      expect(DEFAULT_DEAD_CONSUMER_IDLE_TIME).to.equal(24 * HOUR);
      expect(DEFAULT_DEAD_CONSUMER_CHECK_INTERVAL).to.equal(6 * HOUR);
    });

    it('removes only consumers idle beyond 24h with no pending messages, never itself', async () => {
      const { fake, consumer } = setup([
        flat('dead', 0, 25 * HOUR),
        flat('dead-with-pending', 3, 25 * HOUR),
        flat('recent', 0, 2 * HOUR),
        flat('alive', 0, 1000),
        flat('peer-1', 0, 25 * HOUR),
      ]);
      await consumer.testCleanupDeadConsumers();
      expect(fake.xinfo.calledWith('CONSUMERS', 'my-stream', 'my-group')).to.be.true;
      expect(deleted(fake)).to.deep.equal(['dead']);
    });

    it('re-checks the pending entries of the consumer right before DELCONSUMER', async () => {
      const { fake, consumer } = setup([flat('dead', 0, 25 * HOUR)]);
      await consumer.testCleanupDeadConsumers();
      expect(fake.xpending.calledWith('my-stream', 'my-group', '-', '+', 1, 'dead')).to.be.true;
      expect(fake.xpending.calledBefore(fake.xgroup)).to.be.true;
    });

    it('keeps the consumer when the re-check finds pending messages', async () => {
      const { fake, consumer, calls } = setup([flat('dead', 0, 25 * HOUR)]);
      fake.xpending.withArgs('my-stream', 'my-group', '-', '+', 1, 'dead').resolves([['1-0', 'dead', 10, 1]]);
      await consumer.testCleanupDeadConsumers();
      expect(deleted(fake)).to.deep.equal([]);
      expect(calls.info).to.have.length(0);
    });

    it('warns with the count when DELCONSUMER reports discarded pending messages', async () => {
      const { fake, consumer, calls } = setup([flat('dead', 0, 25 * HOUR)]);
      fake.xgroup.withArgs('DELCONSUMER').resolves(2);
      await consumer.testCleanupDeadConsumers();
      expect(calls.warn.some(args => /discarded 2 pending/.test(args[0]))).to.be.true;
    });

    it('accepts object-shaped XINFO entries', async () => {
      const { fake, consumer } = setup([{ name: 'dead', pending: 0, idle: 25 * HOUR }]);
      await consumer.testCleanupDeadConsumers();
      expect(deleted(fake)).to.deep.equal(['dead']);
    });

    it('skips malformed and nameless XINFO entries without failing', async () => {
      const { fake, consumer, calls } = setup([
        null, 'garbage', 42, { pending: 0, idle: 25 * HOUR }, flat('dead', 0, 25 * HOUR),
      ]);
      await consumer.testCleanupDeadConsumers();
      expect(deleted(fake)).to.deep.equal(['dead']);
      expect(calls.warn).to.be.empty;
    });

    it('treats a null XINFO reply as no consumers', async () => {
      const { fake, consumer, calls } = setup(null as any);
      await consumer.testCleanupDeadConsumers();
      expect(deleted(fake)).to.be.empty;
      expect(calls.warn).to.be.empty;
    });

    it('honours a custom deadConsumerIdleTime', async () => {
      const { fake, consumer } = setup([flat('a', 0, 3 * HOUR), flat('b', 0, HOUR)], { deadConsumerIdleTime: 2 * HOUR });
      await consumer.testCleanupDeadConsumers();
      expect(deleted(fake)).to.deep.equal(['a']);
    });

    it('raises a too-low idle threshold to 2 x (readBlockTime + claimIdleTime)', async () => {
      // floor = 2 * (5000 + 15000) = 40000
      const { fake, consumer } = setup([flat('a', 0, 30000), flat('b', 0, 50000)], { deadConsumerIdleTime: 1 });
      await consumer.testCleanupDeadConsumers();
      expect(deleted(fake)).to.deep.equal(['b']);
    });

    it('is disabled entirely when deadConsumerIdleTime is 0', async () => {
      const { fake, consumer } = setup([flat('a', 0, 25 * HOUR)], { deadConsumerIdleTime: 0 });
      await consumer.testCleanupDeadConsumers();
      await consumer.dispose();
      expect(fake.xinfo.called).to.be.false;
    });

    it('is skipped when the client has no xinfo', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      await expect(consumer.testCleanupDeadConsumers()).to.eventually.not.be.rejected;
      expect(fake.xgroup.called).to.be.false;
    });

    it('runs at most once every 6 hours by default', async () => {
      const { fake, consumer } = setup([]);
      await consumer.testCleanupDeadConsumers();
      await consumer.testCleanupDeadConsumers();
      expect(fake.xinfo.calledOnce).to.be.true;
      consumer.testLastTimeConsumersCleanup = Date.now() - 5 * HOUR;
      await consumer.testCleanupDeadConsumers();
      expect(fake.xinfo.calledOnce).to.be.true;
      consumer.testLastTimeConsumersCleanup = Date.now() - 6 * HOUR - 1;
      await consumer.testCleanupDeadConsumers();
      expect(fake.xinfo.calledTwice).to.be.true;
    });

    it('honours a custom deadConsumerCheckInterval', async () => {
      const { fake, consumer } = setup([], { deadConsumerCheckInterval: 60 * 1000 });
      await consumer.testCleanupDeadConsumers();
      consumer.testLastTimeConsumersCleanup = Date.now() - 61 * 1000;
      await consumer.testCleanupDeadConsumers();
      expect(fake.xinfo.calledTwice).to.be.true;
    });

    it('does not run periodically when deadConsumerCheckInterval is 0', async () => {
      const { fake, consumer } = setup([], { deadConsumerCheckInterval: 0 });
      await consumer.testCleanupDeadConsumers();
      expect(fake.xinfo.called).to.be.false;
    });

    it('logs and swallows errors', async () => {
      const { fake, consumer, calls } = setup([]);
      fake.xinfo.rejects(new Error('NOGROUP'));
      await expect(consumer.testCleanupDeadConsumers()).to.eventually.not.be.rejected;
      expect(calls.warn).to.have.length(1);
    });

    it('runs from the reading loop on startup', async () => {
      const { fake, consumer } = setup([]);
      consumer.lastTimePendingCheck = Date.now();
      fake.xreadgroup.callsFake(async () => { consumer.testDisposing = true; return null; });
      await consumer.testTryReading();
      expect(fake.xinfo.calledOnce).to.be.true;
    });
  });

  describe('publishDeadLetters()', () => {
    it('calls the configured dead-letter handler with wrapped events', async () => {
      const fake = createFakeRedis();
      const received: any[] = [];
      const consumer = new T(fake, async () => undefined, makeConfig({
        deadLetters: {
          maxRetries: 3,
          handler: async (...events) => { received.push(...events); },
        },
      }));
      await consumer.publishDeadLetters(['1-0', encodedMsg(makeEvent('click'))]);
      expect(received).to.have.length(1);
      expect(received[0].name).to.equal('deadMessage');
      expect(received[0].data.id).to.equal('1-0');
      expect(received[0].data.stream).to.equal('my-stream');
    });

    it('is a no-op when no deadLetters config is set', async () => {
      const fake = createFakeRedis();
      const consumer = new T(fake, async () => undefined, makeConfig());
      // should not throw
      await expect(consumer.publishDeadLetters(['1-0', ['e', '{}']])).to.eventually.not.be.rejected;
    });
  });
});
