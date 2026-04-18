import { createRedisClient } from '../utils/redisClient';
import { Job, JobOptions } from './Job';
import Redis, { RedisOptions } from 'ioredis';

export interface QueueOptions {
  connection?: Redis | RedisOptions;
}

export class Queue<T = any> {
  private client: Redis;
  private name: string;

  constructor(name: string, redisOptions: QueueOptions = {}) {
    this.name = name;
    this.client = createRedisClient(redisOptions.connection ?? {});
  }
  private keys = {
    waiting: () => `rqe:${this.name}:waiting`,
    job: (id: string) => `rqe:${this.name}:job:${id}`,
    delayed: () => `rqe:${this.name}:delayed`,
  };

  async add(name: string, data: T, opts: JobOptions = {}): Promise<Job<T>> {
    const job = new Job<T>(name, data, opts);
    const hash = job.toRedisHash();

    // Pipeline: batch HSET + LPUSH in one round trip
    const pipeline = this.client.pipeline();

    pipeline.hset(this.keys.job(job.id), hash);

    if (job.opts.delay > 0) {
      const delayedTimeStamp = Date.now() + job.opts.delay;
      pipeline.zadd(this.keys.delayed(), delayedTimeStamp, job.id);
      console.log(
        `[RQE] Job delayed -> queue:${this.name} id:${job.id} runAt:${new Date(delayedTimeStamp).toISOString()}`,
      );
    } else {
      pipeline.lpush(this.keys.waiting(), job.id);
      console.log(
        `[RQE] Job added -> queue:${this.name} id:${job.id} name:${job.name}`,
      );
    }

    await pipeline.exec();

    return job;
  }

  async getDelayedCount(): Promise<number> {
    return this.client.zcard(this.keys.delayed());
  }

  async getJob(id: string): Promise<Job<T> | null> {
    const hash = await this.client.hgetall(this.keys.job(id));
    if (!hash || Object.keys(hash).length === 0) return null;
    return Job.fromRedisHash(hash);
  }

  async getWaitingCount(): Promise<number> {
    return this.client.llen(this.keys.waiting());
  }
  async close(): Promise<void> {
    await this.client.quit();
  }
}
