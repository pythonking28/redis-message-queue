import Redis, { RedisOptions } from 'ioredis';

export function createRedisClient(
  connection: Redis | RedisOptions = {},
): Redis {
  if (connection instanceof Redis) {
    return connection.duplicate();
  }
  const client = new Redis({
    host: connection.host ?? 'localhost',
    port: connection.port ?? 6379,
    password: connection.password,
    db: connection.db ?? 0,
    maxRetriesPerRequest: null,
    enableReadyCheck: false,
    ...connection,
  });

  client.on('connect', () => console.log(`[RQE] Redis Connected`));
  client.on('error', (err) => console.error('[RQE] Redis error:', err.message));

  return client;
}
