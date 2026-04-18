import { Injectable, Logger } from '@nestjs/common';
import { Job } from '@rqe/queue';
import { Processor, Process } from '@rqe/queue/decorators/processor.decorator';

@Injectable()
@Processor('emails')
export class JobsProcessor {
  private readonly logger = new Logger(JobsProcessor.name);

  @Process('send-welcome')
  async handleSendWelcome(job: Job) {
    this.logger.log(`Sending welcome email to ${job.data.to}`);
    await new Promise((resolve) => setTimeout(resolve, 500));
    return { sendtAt: new Date().toISOString() };
  }

  @Process('send-delayed')
  async handleSendDelayed(job: Job) {
    this.logger.log(`Sending delayed email to %{job.data.to}`);
    await new Promise((resolve) => setTimeout(resolve, 500));

    return { sentAt: new Date().toISOString() };
  }

  
}
