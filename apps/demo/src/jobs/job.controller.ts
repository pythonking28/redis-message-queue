import { Body, Controller, Get, Param, Post } from '@nestjs/common';
import { QueueService } from '@rqe/queue';

@Controller('jobs')
export class JobsController {
  constructor(private readonly queueService: QueueService) {}

  @Post('send-email')
  async sendEmail(@Body() body: { to: string; name: string }) {
    const job = await this.queueService.add('emails', 'send-welcome', body);
    return { jobId: job.id, status: job.status };
  }

  @Post('send-delayed')
  async sendDealyed(@Body() body: { to: string; delay: number }) {
    const job = await this.queueService.add('emails', 'send-delayed', body, {
      delay: body.delay ?? 50000,
      attempts: 3,
      backoff: { type: 'exponential', delay: 1000 },
    });
    return { jobId: job.id, status: job.status };
  }

  @Get(':queueName/:jobId')
  async getJob(
    @Param('queueName') queueName: string,
    @Param('jobId') jobId: string,
  ) {
    const job = await this.queueService.getJob(queueName, jobId);
    if (!job) return { error: 'Job not found' };
    return job;
  }
}
