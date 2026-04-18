# redis-queue-engine

A lightweight, production-grade job queue for Node.js — built on Redis and NestJS. Inspired by BullMQ.

## Features

- 🚀 **Simple API** — enqueue jobs with one line
- ⚙️ **Concurrency control** — process N jobs simultaneously
- 🔁 **Retries with backoff** — fixed or exponential
- ⏰ **Delayed jobs** — schedule work for the future
- 💀 **Stall detection** — auto re-queue jobs from crashed workers
- 📡 **Event system** — subscribe to completed, failed, retrying events
- 💉 **NestJS DI** — decorator-driven, drop-in module

## Architecture

```
Producer (Queue)          Redis                    Consumer (Worker)
────────────────          ─────                    ────────────────
queue.add(name, data) →  rqe:{name}:waiting  →   BLMOVE → processJob()
                         rqe:{name}:active        heartbeat every 5s
                         rqe:{name}:delayed  →   Watchdog promotes on schedule
                         rqe:{name}:job:{id}      HGETALL → Job.fromRedisHash()
                         rqe:{name}:events   →   QueueEvents pub/sub callbacks
```

## Redis Key Schema

| Key | Type | Purpose |
|-----|------|---------|
| `rqe:{name}:waiting` | List | Jobs ready to process |
| `rqe:{name}:active` | List | Jobs currently being processed |
| `rqe:{name}:delayed` | Sorted Set | Delayed jobs (score = run-at timestamp) |
| `rqe:{name}:job:{id}` | Hash | Full job data + metadata |
| `rqe:{name}:events` | Pub/Sub | Job lifecycle events |

## Installation

```bash
npm install ioredis
# clone this repo and import from libs/queue
```

## NestJS Usage

### 1. Register the module

```ts
// app.module.ts
@Module({
  imports: [
    QueueModule.forRoot({
      connection: { host: 'localhost', port: 6379 }
    }),
    JobsModule,
  ],
})
export class AppModule {}
```

### 2. Enqueue jobs via controller

```ts
@Controller('jobs')
export class JobsController {
  constructor(private readonly queueService: QueueService) {}

  @Post('send-email')
  async sendEmail(@Body() body: any) {
    const job = await this.queueService.add('emails', 'send-welcome', body, {
      attempts: 3,
      backoff: { type: 'exponential', delay: 1000 },
    })
    return { jobId: job.id }
  }
}
```

### 3. Process jobs with decorators

```ts
@Injectable()
@Processor('emails')
export class JobsProcessor {
  @Process('send-welcome')
  async handleWelcome(job: Job) {
    await sendEmail(job.data.to)
    return { sentAt: new Date().toISOString() }
  }
}
```

### 4. Subscribe to events

```ts
const events = new QueueEvents('emails', { connection })

events.on('completed', ({ jobId, returnValue }) => {
  console.log(`Job ${jobId} done`, returnValue)
})

events.on('failed', ({ jobId, failedReason }) => {
  console.log(`Job ${jobId} failed: ${failedReason}`)
})

events.on('retrying', ({ jobId, attemptsMade, delay }) => {
  console.log(`Job ${jobId} retrying (attempt ${attemptsMade}) in ${delay}ms`)
})
```

## Standalone Usage (without NestJS)

```ts
import Redis from 'ioredis'
import { Queue, Worker, QueueEvents, Watchdog } from '@rqe/queue'

const connection = new Redis({ host: 'localhost', port: 6379 })

const queue = new Queue('emails', { connection })
const worker = new Worker('emails', async (job) => {
  await sendEmail(job.data.to)
  return { sentAt: new Date().toISOString() }
}, { concurrency: 5, connection })

// delayed job
await queue.add('follow-up', { to: 'user@example.com' }, { delay: 60000 })

// stall detection
const watchdog = new Watchdog('emails', { connection, interval: 10000, stallThreshold: 30000 })
```

## Job Options

```ts
interface JobOptions {
  attempts?: number          // max retry attempts (default: 1)
  delay?: number             // delay in ms before job runs (default: 0)
  backoff?: {
    type: 'fixed' | 'exponential'
    delay: number            // base delay in ms
  }
}
```

## Job Lifecycle

```
waiting → active → completed
                 → failed (all attempts exhausted)
                 → waiting (retry scheduled)
```

## How Stall Detection Works

Each Worker writes a heartbeat timestamp to the job's Redis Hash every 5 seconds while processing. The Watchdog scans the active list periodically — if a job's heartbeat is older than `stallThreshold`, the worker is assumed dead and the job is re-queued to waiting.

## Built With

- [ioredis](https://github.com/luin/ioredis)
- [NestJS](https://nestjs.com)
- TypeScript