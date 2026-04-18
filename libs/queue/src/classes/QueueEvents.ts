import EventEmitter from 'events';
import Redis, { RedisOptions } from 'ioredis';
import { createRedisClient } from '../utils/redisClient';

export interface CompletedPayload {
  jobId: string;
  name: string;
  returnValue: any;
}

export interface FailedPayload {
  jobId: string;
  name: string;
  failedReason: string;
}

export interface ActivePayload {
  jobId: string;
  name: string;
}

export interface RetryingPayload {
  jobId: string;
  name: string;
  attemptsMade: number;
  delay: number;
}

export interface QueueEventOptions {
  connection?: Redis | RedisOptions;
}

export class QueueEvents extends EventEmitter {
  private subscriber: Redis;
  private name: string;
  private channel: string;

  constructor(name: string, opts: QueueEventOptions = {}) {
    super();

    this.name = name;
    this.channel = `rqe:${this.name}:events`;
    this.subscriber = createRedisClient(opts?.connection ?? {});
    this.listen();
  }

  private async listen(): Promise<void> {
    await this.subscriber.subscribe(this.channel);
    console.log(`[RQE] QueueEvents listening -> ${this.channel}`);

    this.subscriber.on('message', (channel, message) => {
      if (channel !== this.channel) return;

      try {
        const payload = JSON.parse(message);
        const { event, ...rest } = payload;
        this.emit(event, rest);
      } catch (error) {
        console.log(`[RQE] Failed to parse event message: `, message);
      }
    });
  }
  on(event: 'completed', listener: (payload: CompletedPayload) => void): this;
  on(event: 'failed', listener: (payload: FailedPayload) => void): this;
  on(event: 'active', listener: (payload: ActivePayload) => void): this;
  on(event: 'retrying', listener: (payload: RetryingPayload) => void): this;
  on(event: string, listener: (...args: any[]) => void): this {
    return super.on(event, listener);
  }

  async close(): Promise<void> {
    await this.subscriber.unsubscribe(this.channel);
    await this.subscriber.quit();
    console.log(`[RQE] QueueEvents closed -> ${this.channel}`);
  }
}
