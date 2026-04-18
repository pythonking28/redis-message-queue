import Redis, { RedisOptions } from 'ioredis';

export interface QueueModuleOptions {
  connection?: Redis | RedisOptions;
}

export interface QueueModuelAsyncOptions {
  useFactory: (
    ...args: any[]
  ) => Promise<QueueModuleOptions> | QueueModuleOptions;
  inject: any[];
}
