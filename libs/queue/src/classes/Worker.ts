import Redis, { RedisOptions } from 'ioredis';
import { Job } from './Job';
import { createRedisClient } from '../utils/redisClient';

export type Processor<T = any> = (job: Job) => Promise<any>;
export interface WorkerOptions {
  concurrency?: number;
  connection?: Redis | RedisOptions;
}

export class Worker<T = any> {
  private client: Redis;
  private blockingClient: Redis; // seperate connection for BRPOPLPUSH
  private name: string;
  private processor: Processor<T>;
  private concurrency: number;
  private activeCount: number = 0;
  private running: boolean = false;

  constructor(name: string, processor: Processor<T>, opts: WorkerOptions = {}) {
    this.name = name;
    this.processor = processor;
    this.concurrency = opts.concurrency ?? 1;
    this.client = createRedisClient(opts.connection ?? {});
    this.blockingClient = createRedisClient(opts.connection ?? {});
    this.run();
  }

  private keys = {
    waiting: () => `rqe:${this.name}:waiting`,
    active: () => `rqe:${this.name}:active`,
    job: (id: string) => `rqe:${this.name}:job:${id}`,
  };

  private async run(): Promise<void> {
    this.running = true;
    console.log(
      `[RQE] Worker started -> queue:${this.name} concurrency:${this.concurrency}`,
    );

    while (this.running) {
      // if at max concurrency, wait before polliing again
      if (this.activeCount >= this.concurrency) {
        await this.sleep(100);
        continue;
      }

      try {
        // blocks until a job appears in waiting - timeout 5s then re-checks
        const result = await this.blockingClient.blmove(
          this.keys.waiting(),
          this.keys.active(),
          'RIGHT',
          'LEFT',
          5,
        );
        if (!result) continue; // timeout loop again
        const jobId = result;
        this.activeCount++;

        this.processJob(jobId).finally(() => {
          this.activeCount--;
        });
      } catch (error) {
        if (this.running) {
          console.error(`[RQE] Worker polling error:`, error);
          await this.sleep(1000);
        }
      }
    }
  }

  private async processJob(jobId: string): Promise<void> {
    const hash = await this.client.hgetall(this.keys.job(jobId));
    if (!hash || Object.keys(hash).length === 0) {
      console.log(`[RQE] Job not found in Redis: ${jobId}`);
      return;
    }

    const job = Job.fromRedisHash<T>(hash);
    // write timestamp every 5  seconds while job is being processed
    const heartBeatInterval = setInterval(async () => {
      await this.client.hset(
        this.keys.job(job.id),
        'heartbeat',
        String(Date.now()),
      );
    }, 5000);
    console.log(`[RQE] Processing job id:${job.id} name${job.name}`);
    try {
      await this.client.hset(
        this.keys.job(job.id),
        'heartbeat',
        String(Date.now()),
      );

      await this.client.hset(this.keys.job(job.id), 'status', 'active');
      await this.publish('active', { jobId: job.id, name: job.name });
      job.attemptsMade++;
      await this.client.hset(
        this.keys.job(job.id),
        'attemptsMade',
        String(job.attemptsMade),
      );

      const result = await this.processor(job);

      //   mark completed

      await this.client.hset(this.keys.job(job.id), {
        status: 'completed',
        returnValue: result ? JSON.stringify(result) : '',
      });
      this.publish('completed', {
        jobId: job.id,
        name: job.name,
        returnValue: result,
      });
      //  remove from active list
      await this.client.lrem(this.keys.active(), 1, job.id);
      console.log(`[RQE] Job completed id:${job.id}`);
    } catch (error: any) {
      // job.attemptsMade++;
      await this.client.hset(
        this.keys.job(job.id),
        'attemptsMade',
        String(job.attemptsMade),
      );
      const shoudlRetry = job.attemptsMade < job.opts.attempts;
      if (shoudlRetry) {
        const delay = this.calculateBackoff(job);
        console.log(
          `[RQE] Job failed, retrying in ${delay}ms -> id:${job.id} attempt:${job.attemptsMade}/${job.opts.attempts}`,
        );
        await this.publish('retrying', {
          jobId: job.id,
          name: job.name,
          attemptsMade: String(job.attemptsMade),
          delay: String(delay),
        });

        // wait backoff duration , then re-push to waiting

        await this.sleep(delay);
        await this.client.hset(this.keys.job(job.id), 'status', 'waiting');
        await this.client.lpush(this.keys.waiting(), job.id);
        await this.client.lrem(this.keys.active(), 1, job.id);
      } else {
        console.log(`[RQE] Job failed id:${job.id} reason:${error.message}`);
        await this.client.hset(this.keys.job(job.id), {
          status: 'failed',
          failedReason: error.message ?? 'Unkown error',
        });
        this.publish('failed', {
          jobId: job.id,
          name: job.name,
          failedReason: error.message ?? 'Unknown Error',
        });
        await this.client.lrem(this.keys.active(), 1, job.id);
      }
    } finally {
      clearInterval(heartBeatInterval);
    }
  }
  async close(): Promise<void> {
    this.running = false;
    await this.client.quit();
    await this.blockingClient.quit();
    console.log(`[RQR] Worker Stopped -> queue:${this.name}`);
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  private async publish(
    event: string,
    payload: Record<string, string>,
  ): Promise<void> {
    const channel = `rqe:${this.name}:events`;
    await this.client.publish(channel, JSON.stringify({ event, ...payload }));
  }

  private calculateBackoff(job: Job): number {
    const { type, delay } = job.opts.backoff;
    if (type === 'exponential') {
      return delay * Math.pow(2, job.attemptsMade - 1);
    }
    return delay;
  }
}
