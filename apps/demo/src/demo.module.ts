import { Module, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { DemoController } from './demo.controller';
import { DemoService } from './demo.service';
import { QueueModule, Watchdog } from '@rqe/queue';
import { JobModule } from './jobs/jobs.module';

@Module({
  imports: [
    QueueModule.forRoot({
      connection: {
        host: 'localhost',
        port: 6379,
      },
    }),
    JobModule,
  ],
  controllers: [DemoController],
  providers: [DemoService],
})
export class DemoModule implements OnModuleInit, OnModuleDestroy {
  private watchdog: Watchdog;

  onModuleInit() {
    this.watchdog = new Watchdog('emails', {
      connection: {
        host: 'localhost',
        port: 6379,
      },
      interval: 1000,
      stallThreshold: 3000,
    });
  }

  async onModuleDestroy() {
    await this.watchdog.close();
  }
}
