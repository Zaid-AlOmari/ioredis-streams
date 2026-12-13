import loggerFactory from '@log4js-node/log4js-api';
import { IRedisClient } from './redis-client';
import { ConsumerBuffer } from './consumer-buffer';
import { ConsumerConfigs, DeadLetterEvent, IEvent, IWaitEvent } from './types';

export type EventProcessor = <T>(
  id: string,
  event: string,
  eventObj: IEvent<T> | IWaitEvent<T>
) => Promise<any>;

export const DEFAULT_DEAD_CONSUMER_IDLE_TIME = 24 * 60 * 60 * 1000;
export const DEFAULT_DEAD_CONSUMER_CHECK_INTERVAL = 6 * 60 * 60 * 1000;

/** PEL entries read per XPENDING call during a claim pass (at least `batchSize`). */
export const CLAIM_SCAN_PAGE_SIZE = 100;
/** XPENDING pages a single claim pass may scan before giving up until the next pass. */
export const CLAIM_SCAN_PAGES = 10;

/** Compares two stream ids (`<ms>-<seq>`) numerically. */
export function compareIds(a: string, b: string): number {
  const [aMs, aSeq = '0'] = a.split('-');
  const [bMs, bSeq = '0'] = b.split('-');
  return compareDecimal(aMs, bMs) || compareDecimal(aSeq, bSeq);
}

function compareDecimal(a: string, b: string): number {
  if (a.length !== b.length) return a.length < b.length ? -1 : 1;
  return a < b ? -1 : a > b ? 1 : 0;
}

function incrementDecimal(n: string): string {
  const digits = n.split('');
  for (let i = digits.length - 1; i >= 0; i--) {
    if (digits[i] !== '9') {
      digits[i] = String(Number(digits[i]) + 1);
      return digits.join('');
    }
    digits[i] = '0';
  }
  return '1' + digits.join('');
}

const MAX_SEQ = '18446744073709551615';

/**
 * The smallest stream id after `id`: an inclusive XPENDING start that excludes `id` itself, which works on
 * Redis 5.0 (the exclusive `(id` form needs 6.2).
 */
export function nextStreamId(id: string): string {
  const [ms, seq = '0'] = id.split('-');
  return seq === MAX_SEQ ? `${incrementDecimal(ms)}-0` : `${ms}-${incrementDecimal(seq)}`;
}

// XINFO CONSUMERS returns each consumer as a flat [key, value, key, value, ...] array (RESP2)
// or as an object (RESP3 / some clients).
function parseInfoEntry(raw: unknown): Record<string, unknown> {
  if (Array.isArray(raw)) {
    const out: Record<string, unknown> = {};
    for (let i = 0; i + 1 < raw.length; i += 2) out[String(raw[i])] = raw[i + 1];
    return out;
  }
  return (raw && typeof raw === 'object') ? raw as Record<string, unknown> : {};
}

export class StreamConsumer {

  protected logger: loggerFactory.Logger;
  protected disposing = false;

  protected lastReadId = '0-0';
  protected checkBacklog = true;

  protected readonly buffer: ConsumerBuffer;
  protected readingLoop: Promise<void> = Promise.resolve();

  constructor(
    protected readonly redis: IRedisClient,
    protected readonly processEvent: EventProcessor,
    protected readonly config: ConsumerConfigs,
  ) {
    this.logger = config.logger
      ?? loggerFactory.getLogger(config.streamName + ':Consumer');

    if (!this.config.batchSize) this.config.batchSize = 5;

    this.buffer = new ConsumerBuffer({
      ack: async (...ids: string[]) => {
        await this.redis.xack(this.config.streamName, this.config.groupName, ...ids);
      },
      error: async (id: string, message: string[], error: Error) => {
        this.logger.error(
          `Error during processMessage on stream '${this.config.streamName}' with id '${id}'`,
          error,
        );
      },
      process: (id: string, message: string[]) => this.processMessage(id, message),
      mode: this.config.mode ?? 'parallel',
      size: this.config.batchSize,
    });
  }

  get size(): number {
    return this.buffer.size;
  }

  async init(): Promise<void> {
    await this.redis.xgroup(
      'CREATE',
      this.config.streamName,
      this.config.groupName,
      '$',
      'MKSTREAM',
    ).catch((err: Error) => {
      if (!err.message.includes('BUSYGROUP')) {
        this.logger.error(err);
        throw err;
      }
    });
    this.logger.trace('Ready...');
  }

  protected running = false;

  /**
   * Starts the reading loop, or resumes it after `dispose()`. Calling it while the loop is already running
   * returns the running loop instead of starting a second one.
   */
  async start(): Promise<void> {
    if (this.running) return this.readingLoop;
    this.logger.trace('Started...');
    this.disposing = false;
    this.running = true;
    this.readingLoop = this.tryReading().finally(() => { this.running = false; });
    await this.readingLoop;
  }

  protected async tryReading(): Promise<void> {
    while (!this.disposing) {
      await this.cleanupDeadConsumers();
      try {
        const claimedAnything = await this.doClaim();
        if (this.disposing) break;
        if (this.claimMore) {
          // More idle entries are likely waiting: claim again right away, with one non-blocking read
          // in between so new messages are not starved while a backlog drains.
          await this.doRead(false);
          continue;
        }
        if (claimedAnything) continue;
        const dataAvailable = await this.doRead();
        if (dataAvailable && !this.disposing) continue;
      } catch (err: any) {
        this.logger.error('Error while tryReading', err);
        if (err && typeof err.message === 'string' && err.message.includes('NOGROUP')) {
          this.checkBacklog = true;
          this.lastReadId = '0-0';
          await this.init();
        }
      }
    }
  }

  lastTimePendingCheck = 0;

  /**
   * Where the next claim pass resumes in the group's pending entries list (PEL). Each pass walks forward
   * from here, so entries that are not idle yet (or keep failing) cannot hide the entries behind them,
   * and wraps back to '-' when it reaches the end.
   */
  protected claimCursor = '-';

  /**
   * Set by a claim pass that filled its batch (or hit its page limit while still clearing entries):
   * more idle entries are likely waiting, so the next pass runs right away instead of after
   * `claimIdleTime`. Each entry still waits `claimIdleTime` between deliveries (XCLAIM min-idle-time).
   */
  protected claimMore = false;

  /**
   * Whether the server supports `XPENDING ... IDLE` (Redis >= 6.2): `undefined` until the first claim pass
   * finds out. With it, Redis skips entries that are not idle yet; without it they are filtered here.
   */
  protected idleFilter: boolean | undefined;

  /**
   * Claims idle pending entries, at most `batchSize` live ones per pass, scanning up to
   * `CLAIM_SCAN_PAGES` pages of the PEL from `claimCursor`. Runs every `claimIdleTime`, or right away
   * after a pass that set `claimMore`.
   *
   * Pending entries whose stream entry no longer exists (trimmed by MAXLEN, or XDEL'd) are XACKed: no
   * consumer can ever process them, and on Redis < 7 XCLAIM keeps them in the PEL (it replies nil for
   * them), so without the ack they pile up there for good. Redis >= 7 drops them from the PEL itself.
   */
  protected async doClaim(): Promise<boolean> {
    if (!this.claimMore && this.lastTimePendingCheck + this.config.claimIdleTime >= Date.now()) return false;
    this.claimMore = false;

    const { streamName, groupName, claimIdleTime } = this.config;
    const batchSize = this.config.batchSize!;
    const pageSize = Math.max(batchSize, CLAIM_SCAN_PAGE_SIZE);
    const firstEntryId = await this.firstStreamEntryId();

    let progressed = false;
    let live = 0;
    let pages = 0;
    let reachedEnd = false;
    while (pages < CLAIM_SCAN_PAGES && live < batchSize && !this.disposing) {
      pages++;
      const pending = await this.pendingPage(this.claimCursor, pageSize);
      this.lastTimePendingCheck = Date.now();
      reachedEnd = !pending || pending.length < pageSize;
      if (!pending || !pending.length) {
        this.claimCursor = '-';
        break;
      }

      const idle = pending.filter(([, , idleTime]) => idleTime >= claimIdleTime);
      // Entries older than the stream's first entry were trimmed: ack them without claiming.
      const trimmed = firstEntryId === undefined
        ? []
        : idle.filter(([id]) => firstEntryId === null || compareIds(id, firstEntryId) < 0);
      if (trimmed.length) {
        await this.ackDeleted(trimmed.map(([id]) => id), 'trimmed');
        progressed = true;
      }
      const trimmedIds = new Set(trimmed.map(([id]) => id));
      const candidates = idle.filter(([id]) => !trimmedIds.has(id));

      let lastExamined = pending[pending.length - 1][0];
      let next = 0;
      while (next < candidates.length && live < batchSize) {
        const chunk = candidates.slice(next, next + (batchSize - live));
        next += chunk.length;
        const claimed = await this.claimChunk(chunk);
        live += claimed;
        progressed = true;
        if (live >= batchSize) lastExamined = chunk[chunk.length - 1][0];
      }

      const stoppedMidPage = live >= batchSize && lastExamined !== pending[pending.length - 1][0];
      this.claimCursor = reachedEnd && !stoppedMidPage ? '-' : nextStreamId(lastExamined);
      if (reachedEnd) break;
    }

    this.claimMore = !this.disposing && (live >= batchSize || (progressed && !reachedEnd && pages >= CLAIM_SCAN_PAGES));
    return progressed;
  }

  /**
   * One page of the PEL from `start`. Uses `XPENDING ... IDLE` when the server supports it (Redis >= 6.2),
   * so Redis skips entries that are not idle yet; the first unsupported reply switches to plain XPENDING.
   */
  protected async pendingPage(start: string, count: number): Promise<[string, string, number, number][]> {
    const { streamName, groupName, claimIdleTime } = this.config;
    if (this.idleFilter !== false) {
      try {
        const page = await this.redis.xpending(streamName, groupName, 'IDLE', claimIdleTime, start, '+', count);
        this.idleFilter = true;
        return page;
      } catch (err: any) {
        const message = err instanceof Error ? err.message : String(err);
        if (this.idleFilter === true || message.includes('NOGROUP')) throw err;
        this.idleFilter = false;
        this.logger.info(`XPENDING IDLE not supported (Redis < 6.2), filtering idle entries client-side: ${message}`);
      }
    }
    return this.redis.xpending(streamName, groupName, start, '+', count);
  }

  /**
   * XCLAIMs `chunk`, dead-letters or buffers what comes back, and acks entries that turn out to be deleted.
   * Returns how many live (existing) entries were claimed.
   */
  protected async claimChunk(chunk: [string, string, number, number][]): Promise<number> {
    const { streamName, groupName, peerName, claimIdleTime } = this.config;
    const ids = chunk.map(([id]) => id);
    const reply: ([string, string[]] | null)[] = await this.redis.xclaim(
      streamName, groupName, peerName, claimIdleTime, ...ids,
    ) ?? [];

    const streamsEntries = reply.filter(
      (entry): entry is [string, string[]] => Array.isArray(entry) && entry.length > 0,
    );
    const returned = new Set(streamsEntries.map(([id]) => id));

    // Not returned: either deleted from the stream (nil on Redis < 7, omitted on >= 7) or no longer
    // claimable (acked, or claimed by another consumer meanwhile). Only ack the ones proven deleted.
    const missing = ids.filter(id => !returned.has(id));
    if (missing.length) {
      const deleted = await this.deletedAmong(missing, reply.length === ids.length);
      if (deleted.length) await this.ackDeleted(deleted, 'deleted');
    }

    const threshold = this.config.deadLetters?.maxRetries ?? Number.MAX_VALUE;
    const deadMessages = chunk.reduce(
      (acc, [id, , , counter]) => (counter >= threshold && returned.has(id) ? acc.add(id) : acc),
      new Set<string>(),
    );

    if (this.config.deadLetters && deadMessages.size) {
      const deadIds = Array.from(deadMessages);
      this.logger.trace('Dead Letters', JSON.stringify(deadIds));
      await this.publishDeadLetters(...streamsEntries.filter(([id]) => deadMessages.has(id)));
      await this.redis.xack(streamName, groupName, ...deadIds);
    }

    const goodEntries = streamsEntries.filter(([id]) => !deadMessages.has(id));
    if (goodEntries.length) {
      this.logger.info('Claimed', goodEntries.length);
      await this.buffer.add(...goodEntries);
    }
    return streamsEntries.length;
  }

  /**
   * The id of the stream's first entry, `null` when the stream is empty, `undefined` when unknown
   * (the client has no `xrange`).
   */
  protected async firstStreamEntryId(): Promise<string | null | undefined> {
    if (!this.redis.xrange) return undefined;
    const first: [string, string[]][] = await this.redis.xrange(this.config.streamName, '-', '+', 'COUNT', 1);
    return first && first.length ? first[0][0] : null;
  }

  /**
   * Which of `ids` (not returned by XCLAIM) no longer exist in the stream. Checked one by one with XRANGE;
   * without `xrange`, falls back to XCLAIM's reply shape: when it has one element per requested id, the
   * missing ones are exactly its nil elements (Redis < 7).
   */
  protected async deletedAmong(ids: string[], replyMatchesRequest: boolean): Promise<string[]> {
    if (!this.redis.xrange) return replyMatchesRequest ? ids : [];
    const deleted: string[] = [];
    for (const id of ids) {
      const entry = await this.redis.xrange(this.config.streamName, id, id);
      if (!entry || !entry.length) deleted.push(id);
    }
    return deleted;
  }

  protected async ackDeleted(ids: string[], reason: 'trimmed' | 'deleted'): Promise<void> {
    await this.redis.xack(this.config.streamName, this.config.groupName, ...ids);
    this.logger.debug(
      `Acked ${ids.length} pending message(s) ${reason} from stream '${this.config.streamName}' ` +
      `(group '${this.config.groupName}'); they cannot be processed`,
    );
  }

  protected async doRead(block = true): Promise<boolean> {
    const streamsEntries: [string, [string, string[]][]][] = await this.redis.xreadgroup(
      'GROUP', this.config.groupName,
      this.config.peerName,
      'COUNT', this.config.batchSize,
      ...(block ? ['BLOCK', this.config.readBlockTime] : []),
      'STREAMS', this.config.streamName,
      this.checkBacklog ? this.lastReadId : '>',
    );

    if (!streamsEntries || streamsEntries.length === 0) {
      this.checkBacklog = false;
      return false;
    }

    for (const [, streamEntries] of streamsEntries) {
      if (streamEntries.length === 0) {
        this.checkBacklog = false;
        return false;
      }
      this.lastReadId = streamEntries[streamEntries.length - 1][0];
      await this.buffer.add(...streamEntries);
    }

    return true;
  }

  protected async processMessage<T>(id: string, message: string[]): Promise<any> {
    let event: string;
    let eventObj: IEvent<T> | IWaitEvent<T>;

    try {
      let value: string;
      [event, value] = message;
      eventObj = JSON.parse(value);
    } catch (err) {
      return this.logger.error(
        'Error while parsing message. Corrupted or wrong-formatted stream message.',
        id, message, err,
      );
    }

    const result = await this.processEvent(id, event, eventObj);

    if ((eventObj as IWaitEvent<T>).wait) {
      const channel = `${eventObj.name}_${eventObj.time}_${(eventObj as IWaitEvent<T>).wait!.source}`;
      await this.redis.publish(channel, JSON.stringify({
        reply: result,
        wait: (eventObj as IWaitEvent<T>).wait,
      }));
    }

    return result;
  }

  /**
   * Stops reading and waits for the in-flight read/claim iteration (and everything it buffered) to finish.
   *
   * This consumer is deliberately NOT removed from the group: XGROUP DELCONSUMER would discard its pending
   * entries (messages whose handler failed and that are waiting for a retry). They stay pending, so the
   * live consumers' `doClaim()` retries them, exactly as for a crashed consumer. Instead, the dead-consumer
   * cleanup runs once here, and its name is removed by a later cleanup once it is idle and owns nothing.
   */
  async dispose(): Promise<void> {
    this.disposing = true;
    await this.readingLoop;
    await this.cleanupDeadConsumers(true);
  }

  protected lastTimeConsumersCleanup = 0;

  /**
   * Removes consumers that have been idle (XINFO CONSUMERS `idle`) longer than `deadConsumerIdleTime` and
   * own no pending messages, e.g. names left behind by stopped or killed pods.
   *
   * Runs from the reading loop every `deadConsumerCheckInterval`, and on `dispose()` (`force`).
   * Live consumers poll (XREADGROUP BLOCK) every `readBlockTime`, so their idle time stays far below the
   * threshold. Uses plain sequential Redis 5.0 commands; never throws.
   */
  protected async cleanupDeadConsumers(force = false): Promise<void> {
    const { streamName, groupName, peerName, readBlockTime, claimIdleTime } = this.config;
    const idleTime = this.config.deadConsumerIdleTime ?? DEFAULT_DEAD_CONSUMER_IDLE_TIME;
    if (!(idleTime > 0) || !this.redis.xinfo) return;

    if (!force) {
      const interval = this.config.deadConsumerCheckInterval ?? DEFAULT_DEAD_CONSUMER_CHECK_INTERVAL;
      if (!(interval > 0)) return;
      if (this.lastTimeConsumersCleanup + interval > Date.now()) return;
    }
    this.lastTimeConsumersCleanup = Date.now();

    const threshold = Math.max(idleTime, 2 * (readBlockTime + claimIdleTime));
    try {
      const consumers: unknown[] = await this.redis.xinfo('CONSUMERS', streamName, groupName);
      for (const raw of consumers ?? []) {
        const info = parseInfoEntry(raw);
        const name = info.name !== undefined ? String(info.name) : undefined;
        if (!name || name === peerName) continue;
        if (Number(info.pending) !== 0 || !(Number(info.idle) > threshold)) continue;
        if (await this.removeConsumerIfNoPending(name)) {
          this.logger.info(`Removed dead consumer '${name}' (idle ${info.idle}ms) from group '${groupName}'`);
        }
      }
    } catch (err) {
      this.logger.warn(`Error while cleaning up dead consumers of group '${groupName}'`, err);
    }
  }

  /**
   * Re-checks that `consumer` owns no pending messages, then runs XGROUP DELCONSUMER
   * (which would otherwise discard them). Returns false when the consumer was kept.
   */
  protected async removeConsumerIfNoPending(consumer: string): Promise<boolean> {
    const { streamName, groupName } = this.config;
    const pending: unknown[] = await this.redis.xpending(streamName, groupName, '-', '+', 1, consumer);
    if (pending && pending.length) return false;
    const discarded = Number(await this.redis.xgroup('DELCONSUMER', streamName, groupName, consumer));
    if (discarded > 0) {
      this.logger.warn(
        `Removing consumer '${consumer}' from group '${groupName}' discarded ${discarded} pending message(s) ` +
        `on stream '${streamName}'. Is the consumer name (peerName) used by more than one process?`,
      );
    }
    return true;
  }

  async publishDeadLetters(...messages: [string, string[]][]): Promise<void> {
    if (!this.config.deadLetters) return;

    const finalEvents: DeadLetterEvent[] = messages.map(([id, message]) => ({
      name: 'deadMessage',
      v: '1.0.0',
      time: Date.now(),
      data: {
        id,
        message,
        stream: this.config.streamName,
        group: this.config.groupName,
      },
      by: { userId: this.config.peerName },
    } as any));

    await this.config.deadLetters.handler(...finalEvents);
  }
}
