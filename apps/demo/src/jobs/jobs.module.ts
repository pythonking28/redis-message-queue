import { Module } from '@nestjs/common';
import { JobsController } from './job.controller';
import { JobsProcessor } from './job.processor';

@Module({
  controllers: [JobsController],
  providers: [JobsProcessor],
})
export class JobModule {}
