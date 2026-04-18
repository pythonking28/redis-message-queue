import { DynamicModule, Module } from '@nestjs/common';
import { QueueService } from './queue.service';
import { QueueModuleOptions } from './interfaces/queue-module-options.interface';
import { DiscoveryModule, MetadataScanner } from '@nestjs/core';
import { QUEUE_MODULE_OPTIONS } from './queue.constants';
import { QueueExplorer } from './queue.explorer';

@Module({})
export class QueueModule {
  static forRoot(options: QueueModuleOptions = {}): DynamicModule {
    return {
      module: QueueModule,
      imports: [DiscoveryModule],
      providers: [
        {
          provide: QUEUE_MODULE_OPTIONS,
          useValue: options,
        },
        MetadataScanner,
        QueueService,
        QueueExplorer,
      ],
      exports: [QueueService],
      global: true, // Makes queue service avaialbel everywhere witout re-importing
    };
  }
}
