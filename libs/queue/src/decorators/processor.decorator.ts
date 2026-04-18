import { SetMetadata } from '@nestjs/common';

export const PROCESSOR_METADATA = 'QUEUE_PROCESSOR';
export const PROCESS_METADATA = 'QUEUE_PROCESS_HANDLER';

// marks a class as a processor for a sepcific queue
export const Processor = (queueName: string): ClassDecorator =>
  SetMetadata(PROCESSOR_METADATA, queueName);

export const Process = (jobName?: string): MethodDecorator =>
  SetMetadata(PROCESS_METADATA, jobName ?? '*');
