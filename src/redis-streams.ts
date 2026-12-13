import loggerFactory from '@log4js-node/log4js-api';
import { randomBytes } from 'crypto';
import { IRedisClient, RedisConfig, getDefaultRedisConfigs, getNewRedisClient, parseClusterString } from './redis-client';
import { StreamConsumer, EventProcessor } from './stream-consumer';
import { augmentEvents } from './events';
import {
  AllowedFactories,
  ConsumerConfigs,
  ConsumerGroup,
  DeadLetterEvent,
  HandleFunction,
  IEvent,
  IWaitEvent,
  NamedEventHandler,
  ProduceFunc,
  RedisStreamsConfig,
  RedisStreamsInputConfig,
  StreamConfigs,
  StreamGroupConsumer,
} from './types';

function parseReply(data: string): { reply?: any; wait?: { id?: string } } | undefined {
  try {
    const message = JSON.parse(data);
    return message && typeof message === 'object' ? message : undefined;
  } catch {
    return undefined;
  }
}

export class RedisStreams {

  protected readonly groups: Map<string, Map<string, StreamGroupConsumer>> = new Map();
  protected readonly config: RedisStreamsConfig;

  /** Every consumer this instance created, with the connection it owns; released by `close()`. */
  protected readonly consumers: { consumer: StreamConsumer; redis: IRedisClient }[] = [];

  /** One subscriber connection shared by every `wait()`; replies are dispatched by channel. */
  private _subscriber: IRedisClient | undefined;
  private readonly replyChannels = new Map<string, { listeners: Set<(data: string) => void>; ready: Promise<unknown> }>();

  constructor(protected readonly peerName: string, config?: Partial<RedisStreamsInputConfig>) {
    this.config = RedisStreams.buildConfig(peerName, config);
  }

  private _producerRedis: IRedisClient | undefined;
  protected getProducerRedis(): IRedisClient {
    if (!this._producerRedis) {
      this._producerRedis = getNewRedisClient(this.config.redis as RedisConfig, this.config.clusterOptions);
    }
    return this._producerRedis;
  }

  protected getConsumerRedis(): IRedisClient {
    return getNewRedisClient(this.config.redis as RedisConfig, this.config.clusterOptions);
  }

  private getSubscriber(): IRedisClient {
    if (!this._subscriber) {
      this._subscriber = this.getConsumerRedis();
      this._subscriber.on('message', (channel: string, data: string) => {
        const entry = this.replyChannels.get(channel);
        if (entry) entry.listeners.forEach(listener => listener(data));
      });
    }
    return this._subscriber;
  }

  /** Listens on `channel` until the returned function is called; resolves once the subscription is active. */
  private async listen(channel: string, listener: (data: string) => void): Promise<() => void> {
    const subscriber = this.getSubscriber();
    let entry = this.replyChannels.get(channel);
    if (!entry) {
      entry = { listeners: new Set(), ready: Promise.resolve(subscriber.subscribe(channel)) };
      this.replyChannels.set(channel, entry);
    }
    const current = entry;
    current.listeners.add(listener);
    const stop = () => {
      current.listeners.delete(listener);
      if (current.listeners.size === 0 && this.replyChannels.get(channel) === current) {
        this.replyChannels.delete(channel);
        Promise.resolve(subscriber.unsubscribe(channel)).catch(() => {});
      }
    };
    try {
      await current.ready;
    } catch (err) {
      stop();
      throw err;
    }
    return stop;
  }

  /**
   * Stops every consumer this instance started (waiting for in-flight messages and their acks), then closes
   * all of its Redis connections so the process can exit. The instance cannot be used afterwards.
   */
  async close(): Promise<void> {
    await Promise.all(this.consumers.map(({ consumer }) => consumer.dispose()));
    for (const { redis } of this.consumers.splice(0)) redis.disconnect();
    this.replyChannels.clear();
    this._subscriber?.disconnect();
    this._subscriber = undefined;
    this._producerRedis?.disconnect();
    this._producerRedis = undefined;
  }

  private static buildConfig(
    peerName: string,
    config?: Partial<RedisStreamsInputConfig>,
  ): RedisStreamsConfig {
    let clusterNodes: { host: string; port: number }[] | undefined;
    if (config?.redis && 'cluster' in config.redis) {
      clusterNodes = parseClusterString((config.redis as { cluster: string }).cluster);
    }

    const redis = clusterNodes
      ? clusterNodes
      : ((config?.redis && !('cluster' in config.redis)) ? config.redis : getDefaultRedisConfigs());

    return {
      redis: redis as any,
      logger: config?.logger ?? loggerFactory.getLogger(peerName),
      ...(config?.deadLetters ? { deadLetters: config.deadLetters } : {}),
      ...(config?.clusterOptions ? { clusterOptions: config.clusterOptions } : {}),
      ...(config?.consumerName ? { consumerName: config.consumerName } : {}),
    } as RedisStreamsConfig;
  }

  private buildConsumerConfigs(
    streamName: string,
    groupName: string,
    config?: Partial<StreamConfigs>,
  ): ConsumerConfigs {
    const base: ConsumerConfigs = {
      claimIdleTime: 15000,
      groupName,
      batchSize: 5,
      mode: 'parallel',
      readBlockTime: 5000,
      peerName: this.config.consumerName ?? this.peerName,
      maxLen: 100000,
      streamName,
      deadLetters: this.config.deadLetters
        ? {
            maxRetries: this.config.deadLetters.maxRetries,
            handler: async (...events: DeadLetterEvent[]) => {
              /* istanbul ignore next */
              if (!this.config.deadLetters) return;
              const pipeline = this.getProducerRedis().pipeline();
              this.doProduce(pipeline, this.config.deadLetters.stream, this.config.deadLetters.maxSize, ...events);
              await pipeline.exec();
            },
          }
        : undefined,
    };
    return Object.assign(base, config ?? {});
  }

  protected registerConsumer(
    streamName: string,
    groupName: string,
    handlers: Map<string, NamedEventHandler>,
    config: ConsumerConfigs,
  ): StreamConsumer {
    const unhandled = new Set<string>();
    const handler: EventProcessor = async <T>(id: string, event: string, eventObj: IEvent<T>) => {
      let handle = handlers.get(event);
      if (!handle) handle = handlers.get('*');
      if (!handle) {
        if (!unhandled.has(event)) {
          unhandled.add(event);
          this.config.logger.warn(
            `No handler for event '${event}' on stream '${streamName}' (group '${groupName}'): such messages ` +
            'are acknowledged without processing. Register a handler, or a \'*\' handler, to process them.',
          );
        }
        return;
      }
      return handle(id, eventObj);
    };
    const redis = this.getConsumerRedis();
    const consumer = new StreamConsumer(redis, handler, config);
    this.consumers.push({ consumer, redis });
    return consumer;
  }

  private getStreamsMap(groupName: string): Map<string, StreamGroupConsumer> {
    let streams = this.groups.get(groupName);
    if (!streams) {
      streams = new Map();
      this.groups.set(groupName, streams);
    }
    return streams;
  }

  group(groupName: string): ConsumerGroup {
    const streams = this.getStreamsMap(groupName);
    return {
      stream: (streamName: string, config?: Partial<StreamConfigs>) => {
        const existing = streams.get(streamName);
        if (existing) {
          if (config) {
            this.config.logger.warn(
              `Stream '${streamName}' of group '${groupName}' already exists: the config passed now is ignored.`,
            );
          }
          return existing;
        }
        const newStream = this.buildStream(streamName, groupName, config);
        streams.set(streamName, newStream);
        return newStream;
      },
    };
  }

  private buildStream(
    streamName: string,
    groupName: string,
    config?: Partial<StreamConfigs>,
  ): StreamGroupConsumer {
    const handlers = new Map<string, NamedEventHandler>();
    const readyConfigs = this.buildConsumerConfigs(streamName, groupName, config);
    const consumer = this.registerConsumer(streamName, groupName, handlers, readyConfigs);

    const consume = async () => {
      await consumer.init();
      consumer.start();
      return {
        stop: () => consumer.dispose(),
        continue: () => { consumer.start(); },
      };
    };

    const handle = ((event: string | '*', handler: NamedEventHandler<any>) => {
      if (handlers.has(event as string)) {
        this.config.logger.warn(
          `Handler for event '${event}' on stream '${streamName}' replaced: only one handler per event is kept.`,
        );
      }
      handlers.set(event as string, handler);
      return { handle, consume };
    }) as HandleFunction<any>;

    // Per-stream pipeline — isolated, not shared across streams
    let _currentPipeline: IRedisClient | undefined;
    const getRedisPipeline = (): IRedisClient => {
      if (!_currentPipeline) _currentPipeline = this.getProducerRedis().multi();
      return _currentPipeline;
    };

    const produceMany: ProduceFunc = <T>(...events: IEvent<T>[]) => {
      const pipeline = this.doProduce(getRedisPipeline(), streamName, readyConfigs.maxLen, ...events);
      return {
        produceMany,
        flush: async () => {
          _currentPipeline = undefined;
          await pipeline.exec();
        },
      };
    };

    const produce = <T, R = any>(...events: (IEvent<T> | IWaitEvent<T>)[]) => {
      if (events.length === 1 && (events[0] as IWaitEvent<T>).wait) {
        // A unique id per request: the reply channel (name_time_source) can be shared by two requests in the
        // same millisecond. Repliers echo the whole `wait` object, so older repliers carry the id back too.
        const original = events[0] as IWaitEvent<T>;
        const waitEvent: IWaitEvent<T> = {
          ...original,
          wait: { ...original.wait, id: original.wait.id ?? randomBytes(8).toString('hex') },
        };
        const pipeline = this.doProduce(
          this.getProducerRedis().pipeline(),
          streamName,
          readyConfigs.maxLen,
          waitEvent,
        );
        return {
          wait: async (timeout: number): Promise<R> => {
            const channel = `${waitEvent.name}_${waitEvent.time}_${waitEvent.wait.source}`;
            let timerId: NodeJS.Timeout | undefined;
            let stopListening: (() => void) | undefined;
            try {
              return await new Promise<R>((resolve, reject) => {
                timerId = setTimeout(() => reject(new Error('Timeout')), timeout);
                this.listen(channel, (data: string) => {
                  const message = parseReply(data);
                  if (!message) return; // not a reply: ignore it rather than throw in the subscriber
                  // A reply without an id comes from a replier on an old version: accept it as before.
                  if (message.wait?.id && message.wait.id !== waitEvent.wait.id) return;
                  resolve(message.reply);
                })
                  .then(stop => {
                    stopListening = stop;
                    return pipeline.exec();
                  })
                  .catch(reject);
              });
            } finally {
              if (stopListening) stopListening();
              /* istanbul ignore next */
              if (timerId) clearTimeout(timerId);
            }
          },
        };
      }

      const pipeline = this.doProduce(
        this.getProducerRedis().pipeline(),
        streamName,
        readyConfigs.maxLen,
        ...events,
      );
      return pipeline.exec().then(() => {});
    };

    const streamObj: StreamGroupConsumer = {
      consume,
      handle,
      produceMany,
      produce,
      with: (events) => augmentEvents(events, streamObj),
    };

    return streamObj;
  }

  private doProduce<T>(
    pipeline: IRedisClient,
    stream: string,
    maxLen?: number,
    ...events: IEvent<T>[]
  ): IRedisClient {
    if (events.length === 0) return pipeline;
    for (const one of events) {
      const eventString = JSON.stringify(one);
      if (typeof maxLen === 'number') {
        pipeline = pipeline.xadd(stream, 'MAXLEN', '~', String(maxLen), '*', one.name, eventString) as any;
      } else {
        pipeline = pipeline.xadd(stream, '*', one.name, eventString) as any;
      }
    }
    return pipeline;
  }
}
