import loggerFactory from '@log4js-node/log4js-api';
import type { ClusterOptions, RedisOptions } from 'ioredis';

export interface IEvent<T> {
  time: number;
  name: string;
  v: string;
  data: T;
}

export interface IWaitEvent<T> extends IEvent<T> {
  /** `id` is set by `produce()` (unique per request) so a reply reaches only the request it answers. */
  wait: { source: string; id?: string };
}

export type DeadLetterEvent = IEvent<{
  id: string;
  message: string[];
  stream: string;
  group: string;
}>;

export type RedisStreamsConfig = {
  redis: RedisOptions | { host: string; port: number }[];
  clusterOptions?: ClusterOptions;
  logger: loggerFactory.Logger;
  /**
   * The consumer name used in every consumer group (default: the `peerName` passed to the constructor).
   * It must be unique per running process: processes sharing a name share pending messages and dead-consumer
   * bookkeeping. In Kubernetes, the pod name is a good choice.
   */
  consumerName?: string;
  deadLetters?: {
    stream: string;
    maxRetries: number;
    maxSize: number;
  };
};

export type RedisStreamsInputConfig = Omit<RedisStreamsConfig, 'redis'> & {
  /**
   * Any ioredis connection options (`host`, `port`, `password`, `username`, `db`, `tls`, ...), or a cluster
   * seed list (`'host1:port1,host2:port2'`, with options in `clusterOptions.redisOptions`).
   */
  redis:
    | RedisOptions
    | { cluster: string };
  clusterOptions?: ClusterOptions;
};

export type StreamConfigs = {
  readBlockTime: number;
  claimIdleTime: number;
  batchSize: number;
  mode: 'parallel' | 'serial';
  maxLen: number;
  /**
   * Consumers in the group that have been idle (XINFO CONSUMERS `idle`) longer than this and own no
   * pending messages are removed from the group (e.g. names left behind by stopped or killed pods).
   * `0` disables the cleanup. Default: 86400000 (24 hours). Values lower than
   * `2 × (readBlockTime + claimIdleTime)` are raised to that floor.
   */
  deadConsumerIdleTime?: number;
  /**
   * How often each consumer runs the dead-consumer cleanup. It also runs once on startup and once when
   * the consumer is stopped. `0` disables the periodic run (it still runs on stop).
   * Default: 21600000 (6 hours).
   */
  deadConsumerCheckInterval?: number;
};

export type ConsumerConfigs = StreamConfigs & {
  peerName: string;
  streamName: string;
  groupName: string;
  logger?: loggerFactory.Logger;
  deadLetters?: {
    handler: (...event: DeadLetterEvent[]) => Promise<void>;
    maxRetries: number;
  };
};

export type NamedEventHandler<E = IEvent<any>> = (id: string, event: E) => Promise<any>;

export type ConsumeFunctions = {
  consume: () => Promise<{
    stop: () => Promise<void>;
    continue: () => void;
  }>;
};

type NamedEvent<T, N extends string> = IEvent<T> & { name: N };
type NamedWaitEvent<T, N extends string, ReplyType = any> = IWaitEvent<T> & { name: N };
type _ReplyType = any; // kept for NamedWaitEvent ReplyType usage below

export type ProduceFunc = (...events: IEvent<any>[]) => {
  produceMany: ProduceFunc;
  flush: () => Promise<void>;
};

export type StreamGroupConsumer = ConsumeFunctions & {
  handle: HandleFunction<any>;
  produce: (...events: (IEvent<any> | IWaitEvent<any>)[]) => Promise<void> | {
    wait: (timeout: number) => Promise<any>;
  };
  produceMany: ProduceFunc;
  with: <O extends AllowedFactories<O>>(events: O) => WithTypedHandlers<O>;
};

export type ConsumerGroup = {
  stream: (streamName: string, config?: Partial<StreamConfigs>) => StreamGroupConsumer;
};

type _ReturnType<T> = T extends (...args: any[]) => infer R ? R : any;
type ReplyTypeOf<T> = T extends NamedWaitEvent<any, string, infer Reply> ? Reply : any;
type DataOfHandler<T> = T extends (...args: any[]) => IEvent<infer R> ? R : any;
type ArgsOf<T> = T extends (...args: infer Args) => any ? Args : never;

export type AllowedFactories<T> = {
  [name in keyof T]: (...args: any[]) => IEvent<DataOfHandler<T[name]>> | IWaitEvent<DataOfHandler<T[name]>>;
};

export type HandleFunction<T> = <N extends keyof T | '*'>(
  event: N,
  handler: NamedEventHandler<N extends keyof T ? _ReturnType<T[N]> : IEvent<any>>
) => { handle: HandleFunction<T> } & ConsumeFunctions;

type WithTypedHandlers<T> = PromisifiedFunctionsMap<T> & {
  handle: HandleFunction<T>;
} & Omit<StreamGroupConsumer, 'handle'>;

type PromisifiedFunctionsMap<T> = {
  [func in keyof T]: (...args: ArgsOf<T[func]>) => _ReturnType<T[func]> extends { wait: { source: string } }
    ? { wait: (timeout: number) => Promise<ReplyTypeOf<_ReturnType<T[func]>>> }
    : Promise<void>;
};

export type { NamedEvent, NamedWaitEvent, WithTypedHandlers, PromisifiedFunctionsMap };
