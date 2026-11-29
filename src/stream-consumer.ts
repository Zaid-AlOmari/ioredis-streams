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

  async start(): Promise<void> {
    this.logger.trace('Started...');
    this.readingLoop = this.tryReading();
    await this.readingLoop;
  }

  protected async tryReading(): Promise<void> {
    while (!this.disposing) {
      await this.cleanupDeadConsumers();
      try {
        const claimedAnything = await this.doClaim();
        if (claimedAnything && !this.disposing) continue;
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

  protected async doClaim(): Promise<boolean> {
    if (this.lastTimePendingCheck + this.config.claimIdleTime >= Date.now()) return false;

    const allPending: [string, string, number, number][] = await this.redis.xpending(
      this.config.streamName,
      this.config.groupName,
      '-', '+', this.config.batchSize!,
    );
    this.lastTimePendingCheck = Date.now();

    const result = allPending.filter(([, , idleTime]) => idleTime >= this.config.claimIdleTime);
    if (!result.length) return false;

    const toBeClaimedMessages = result.map(([id]) => id);
    const streamsEntries: [string, string[]][] = await this.redis.xclaim(
      this.config.streamName,
      this.config.groupName,
      this.config.peerName,
      this.config.claimIdleTime,
      ...toBeClaimedMessages,
    );

    const deadMessages = result.reduce((acc, [id, , , counter]) => {
      const threshold = this.config.deadLetters?.maxRetries ?? Number.MAX_VALUE;
      return counter >= threshold ? acc.add(id) : acc;
    }, new Set<string>());

    if (this.config.deadLetters && deadMessages.size) {
      const deadIds = Array.from(deadMessages);
      this.logger.trace('Dead Letters', JSON.stringify(deadIds));
      const deadEntries = streamsEntries.filter(
        entry => Array.isArray(entry) && entry.length && deadMessages.has(entry[0]),
      );
      await this.publishDeadLetters(...deadEntries);
      await this.redis.xack(this.config.streamName, this.config.groupName, ...deadIds);
    }

    const goodEntries = streamsEntries.filter(
      entry => Array.isArray(entry) && entry.length && !deadMessages.has(entry[0]),
    );
    if (goodEntries.length) {
      this.logger.info('Claimed', goodEntries.length);
      await this.buffer.add(...goodEntries);
    }

    return true;
  }

  protected async doRead(): Promise<boolean> {
    const streamsEntries: [string, [string, string[]][]][] = await this.redis.xreadgroup(
      'GROUP', this.config.groupName,
      this.config.peerName,
      'COUNT', this.config.batchSize,
      'BLOCK', this.config.readBlockTime,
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
