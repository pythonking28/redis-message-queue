export const QUEUE_MODULE_OPTIONS = 'QUEUE_MODULE_OPTIONS';
export const QUEUE_CONNECTION = 'QUEUE_CONNECTION';
export const getQueueToken = (name: string) => `QUEUE_${name.toUpperCase()}`;
export const getQueueWorkerToken = (name: string) =>
  `WORKER_${name.toUpperCase()}`;
