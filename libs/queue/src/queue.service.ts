import { Inject, Injectable } from '@nestjs/common';
import { Job, JobOptions, Queue } from './classes';
import { QUEUE_MODULE_OPTIONS } from './queue.constants';
import type { QueueModuleOptions } from './interfaces/queue-module-options.interface';

@Injectable()
export class QueueService {
  private queues: Map<string, Queue> = new Map();

  constructor(@Inject(QUEUE_MODULE_OPTIONS) private opts: QueueModuleOptions) {}

  getQueue(name: string): Queue | undefined {
    if (!this.queues.has(name)) {
      this.queues.set(
        name,
        new Queue(name, { connection: this.opts.connection }),
      );
    }
    return this.queues.get(name);
  }

  async add<T = any>(
    queueName: string,
    jobName: string,
    data: T,
    opts: JobOptions = {},
  ): Promise<Job<T>> {
    return this.getQueue(queueName)?.add(jobName, data, opts) as Promise<
      Job<T>
    >;
  }

  async getJob<T = any>(
    queueName: string,
    jobId: string,
  ): Promise<Job<T> | null> {
    return this.getQueue(queueName)?.getJob(jobId) as Promise<Job<T> | null>;
  }
}
