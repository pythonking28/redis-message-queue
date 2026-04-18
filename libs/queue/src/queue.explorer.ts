import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import { DiscoveryService, MetadataScanner, Reflector } from '@nestjs/core';
import type { QueueModuleOptions } from './interfaces/queue-module-options.interface';
import { QUEUE_MODULE_OPTIONS } from './queue.constants';
import {
  PROCESS_METADATA,
  PROCESSOR_METADATA,
} from './decorators/processor.decorator';
import { Job, Worker } from './classes';

@Injectable()
export class QueueExplorer implements OnModuleInit {
  private workers: Worker[] = [];

  constructor(
    private readonly discoveryService: DiscoveryService,
    private readonly metadataScanner: MetadataScanner,
    private readonly reflector: Reflector,
    @Inject(QUEUE_MODULE_OPTIONS) private opts: QueueModuleOptions,
  ) {}

  onModuleInit() {
    this.explore();
  }

  private explore() {
    const providers = this.discoveryService.getProviders();

    for (const wrapper of providers) {
      const { instance } = wrapper;

      if (!instance || !instance.constructor) continue;

      const queueName = this.reflector.get<string>(
        PROCESSOR_METADATA,
        instance.constructor,
      );

      if (!queueName) continue;

      const handlers = new Map<string, (job: Job) => Promise<any>>();
      const prototype = Object.getPrototypeOf(instance);

      const methods = this.metadataScanner.getAllMethodNames(prototype);

      for (const methodName of methods) {
        const jobName = this.reflector.get<string>(
          PROCESS_METADATA,
          instance[methodName],
        );

        if (jobName)
          [handlers.set(jobName, instance[methodName].bind(instance))];
      }

      //   boot a workere for this queue

      const worker = new Worker(
        queueName,
        async (job: Job) => {
          const handler = handlers.get(job.name) ?? handlers.get('*');
          if (!handler) {
            throw new Error(
              `No handler found for job: ${job.name} in queue: ${queueName}`,
            );
          }
          return handler(job);
        },
        {
          connection: this.opts.connection,
        },
      );

      this.workers.push(worker);
      console.log(
        `[RQE] Worker registered -> queue: ${queueName} handlers:[${[...handlers.keys()].join(', ')}]`,
      );
    }
  }

  async onModuleDestroy() {
    await Promise.all(this.workers.map((w) => w.close()));
  }
}
