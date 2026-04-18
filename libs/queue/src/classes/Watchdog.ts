import Redis, { RedisOptions } from 'ioredis';
import { createRedisClient } from '../utils/redisClient';

export interface WatchdogOptions {
  interval?: number;
  stallThreshold?: number;
  connection?: Redis | RedisOptions;
}

export class Watchdog {
  private client: Redis;
  private name: string;
  private interval: number;
  private stallThreshold: number;
  private timer: NodeJS.Timeout | null = null;
  constructor(name: string, opts: WatchdogOptions) {
    this.name = name;
    this.interval = opts?.interval ?? 10000;
    this.stallThreshold = opts?.stallThreshold ?? 3000;
    this.client = createRedisClient(opts.connection ?? {});
    this.start();
  }

  private keys = {
    active: () => `rqe:${this.name}:active`,
    waiting: () => `rqe:${this.name}:waiting`,
    job: (id: string) => `rqe:${this.name}:job:${id}`,
    dealyed: () => `rqe:${this.name}:delayed`,
  };

  private start() {
    console.log(
      `[RQE] Watching started -> queue:${this.name} interval:${this.interval}ms stallThreshold:${this.stallThreshold}ms`,
    );
    this.timer = setInterval(() => this.check(), this.interval);
  }

  private async check(): Promise<void> {
    await this.promoteDelayed();
    // get all job ids currently in the active list

    const activeIds = await this.client.lrange(this.keys.active(), 0, -1);

    if (activeIds.length === 0) return;
    const now = Date.now();

    for (const jobId of activeIds) {
      const hash = await this.client.hgetall(this.keys.job(jobId));
      if (!hash || Object.keys(hash).length === 0) {
        // hash missing, orphaend ID, clean it up
        await this.client.lrem(this.keys.active(), 1, jobId);
        console.log(`[RQE] Watchdog removed for orpahend job id :${jobId}`);
        continue;
      }

      const heartbeat = Number(hash.heartbeat);
      const age = now - heartbeat;

      if (age > this.stallThreshold) {
        console.log(
          `[RQE] Watchdog detected stalled job id:${jobId} age:${age}ms -> re-queuing`,
        );

        // req-queue back to waiting
        await this.client.hset(this.keys.job(jobId), 'status', 'waiting');
        await this.client.lpush(this.keys.waiting(), jobId);
        await this.client.lrem(this.keys.active(), 1, jobId);
      }
    }
  }

  async close(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    await this.client.quit();
    console.log(`[RQE Watchdog stopped -> queue:${this.name}]`);
  }

  async promoteDelayed(): Promise<void> {
    const now = Date.now();

    const dueIds = await this.client.zrangebyscore(this.keys.dealyed(), 0, now);

    if (dueIds.length === 0) return;

    console.log(
      `[RQE] Watchdog promoting ${dueIds.length} delayed job(s) to waiting`,
    );
    const pipeline = this.client.pipeline();
    for (const jobId of dueIds) {
      pipeline.hset(this.keys.job(jobId), 'status', 'waiting');
      pipeline.lpush(this.keys.waiting(), jobId);
      pipeline.zrem(this.keys.dealyed(), jobId);
    }
    await pipeline.exec();
  }
}
