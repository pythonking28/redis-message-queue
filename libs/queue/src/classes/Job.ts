export type JobStatus = 'waiting' | 'active' | 'completed' | 'failed';
export interface JobOptions {
  attempts?: number;
  delay?: number;
  backoff?: {
    type: 'fixed' | 'exponential';
    delay: number;
  };
}
export class Job<T = any> {
  id: string;
  name: string;
  data: T;
  opts: Required<JobOptions>;
  status: JobStatus;
  timestamp: number;
  attemptsMade: number;
  failedReason?: string;
  returnValue: any;

  constructor(name: string, data: T, opts: JobOptions = {}, id?: string) {
    this.id = id ?? Job.generateId();
    this.name = name;
    this.data = data;
    this.opts = {
      attempts: opts.attempts ?? 1,
      delay: opts.delay ?? 0,
      backoff: opts.backoff ?? { type: 'fixed', delay: 0 },
    };
    this.status = 'waiting';
    this.timestamp = Date.now();
    this.attemptsMade = 0;
  }

  //   Serialize to flat object for Redis HSET
  toRedisHash(): Record<string, string> {
    return {
      id: this.id,
      name: this.name,
      data: JSON.stringify(this.data),
      opts: JSON.stringify(this.opts),
      status: this.status,
      timestamp: String(this.timestamp),
      attemptsMade: String(this.attemptsMade),
      failedReason: this.failedReason ?? '',
      returnValue: this.returnValue ? JSON.stringify(this.returnValue) : '',
    };
  }

  //   Deserialze from Redis HGETALL response
  static fromRedisHash<T>(hash: Record<string, string>): Job<T> {
    console.log("opts", hash.opts)
    console.log("data", hash.data)
    const job = new Job<T>(
      hash.name,
      JSON.parse(hash.data),
      JSON.parse(hash.opts),
      hash.id,
    );
    job.status = hash.status as JobStatus;
    job.timestamp = Number(hash.timestamp);
    job.attemptsMade = Number(hash.attemptsMade);
    job.failedReason = hash.failedReason || undefined;
    job.returnValue = hash.returnValue
      ? JSON.parse(hash.returnValue)
      : undefined;

    console.log('job', job);
    return job;
  }

  private static generateId(): string {
    return `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
  }
}
