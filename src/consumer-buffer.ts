export type ConsumerBufferConfigs = {
  ack: (...ids: string[]) => Promise<void>;
  process: (id: string, message: string[]) => Promise<any>;
  error: (id: string, message: string[], error: Error) => Promise<void>;
  mode: 'parallel' | 'serial';
  size: number;
};

export class ConsumerBuffer {

  private buffer: [string, string[]][] = [];
  private isDoing = false;

  // Parallel mode: ids whose processing succeeded, waiting for the next XACK flush.
  private pendingAcks: string[] = [];
  private ackFlush: Promise<void> | undefined;

  constructor(private readonly configs: ConsumerBufferConfigs) {}

  get size(): number {
    return this.configs.size;
  }

  async add(...rawMessages: [string, string[]][]): Promise<void> {
    this.buffer.push(...rawMessages);
    return this.do();
  }

  private async do(): Promise<void> {
    if (this.isDoing) return;
    this.isDoing = true;

    const operations: Promise<void>[] = [];

    while (this.buffer.length) {
      const [id, message] = this.buffer.shift()!;

      if (this.configs.mode === 'serial') {
        const succeeded = await this.configs.process(id, message)
          .then(() => true)
          .catch(async err => {
            await this.configs.error(id, message, err).catch(() => {});
            return false;
          });
        if (succeeded) await this.configs.ack(id);
      } else {
        // Each message is acked as soon as it succeeds, so a slow message no longer holds back the acks of
        // the rest of its batch (which another consumer could then claim and process a second time).
        const operation = this.configs.process(id, message)
          .then(
            () => true,
            async err => {
              await this.configs.error(id, message, err).catch(() => {});
              return false;
            },
          )
          .then(succeeded => (succeeded ? this.ackSoon(id) : undefined));
        operations.push(operation);
      }
    }

    this.isDoing = false;

    if (this.configs.mode === 'parallel') {
      await Promise.all(operations);
    }
  }

  /**
   * Queues `id` for acknowledgement. Messages that finish in the same event-loop turn share one XACK;
   * the returned promise settles when that XACK does.
   */
  private ackSoon(id: string): Promise<void> {
    this.pendingAcks.push(id);
    if (!this.ackFlush) {
      this.ackFlush = new Promise<void>((resolve, reject) => {
        setImmediate(() => {
          const ids = this.pendingAcks;
          this.pendingAcks = [];
          this.ackFlush = undefined;
          this.configs.ack(...ids).then(resolve, reject);
        });
      });
    }
    return this.ackFlush;
  }
}
