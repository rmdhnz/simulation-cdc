export function parseSettings(env: Record<string, unknown>) {
  function value(key: string, fallback: string) {
    const raw = env[key] ?? fallback;
    if (typeof raw !== 'string' || !raw.trim())
      throw new Error(`${key} must be a non-empty string`);
    return raw;
  }
  function number(
    key: string,
    fallback: number,
    min: number,
    max: number,
    integral = true,
  ) {
    const n = Number(value(key, String(fallback)));
    if (
      !Number.isFinite(n) ||
      (integral && !Number.isSafeInteger(n)) ||
      n < min ||
      n > max
    )
      throw new Error(
        `${key} must be ${integral ? 'an integer' : 'a number'} in [${min}, ${max}]`,
      );
    return n;
  }
  function flag(key: string, fallback: boolean) {
    const raw = value(key, String(fallback));
    if (raw !== 'true' && raw !== 'false')
      throw new Error(`${key} must be true or false`);
    return raw === 'true';
  }

  const broker = value('MESSAGE_BROKER', 'kafka');
  if (broker !== 'kafka' && broker !== 'rabbitmq')
    throw new Error('MESSAGE_BROKER must be kafka or rabbitmq');
  const brokers = value('KAFKA_BROKERS', 'localhost:29092')
    .split(',')
    .map((s) => s.trim());
  for (const address of brokers) {
    const match = /^([^\s:/]+):(\d+)$/.exec(address);
    if (!match || Number(match[2]) < 1 || Number(match[2]) > 65535)
      throw new Error(
        'KAFKA_BROKERS must be a comma-separated list of host:port',
      );
  }
  const topic = value('KAFKA_TOPIC', 'banking.transactions');
  if (!/^[A-Za-z0-9._-]{1,249}$/.test(topic) || ['.', '..'].includes(topic))
    throw new Error('Invalid KAFKA_TOPIC');
  const eventFormat = value('KAFKA_EVENT_FORMAT', 'simulation');
  if (eventFormat !== 'simulation' && eventFormat !== 'debezium')
    throw new Error('KAFKA_EVENT_FORMAT must be simulation or debezium');
  const nodeEnv = value('NODE_ENV', 'development');
  if (!['development', 'production', 'test'].includes(nodeEnv))
    throw new Error('Invalid NODE_ENV');
  return {
    port: number('APP_PORT', 3000, 1, 65535),
    nodeEnv,
    broker,
    enabled: flag('SIMULATOR_ENABLED', true),
    rate: number('EVENTS_PER_SECOND', 1, 1, 1000),
    capacity: number('MAX_ACTIVE_TRANSACTIONS', 10000, 1, 1000000),
    delayMs: number('UPDATE_DELAY_MS', 5000, 0, 86400000),
    deleteProbability: number('DELETE_PROBABILITY', 0.05, 0, 1, false),
    logMessages: flag('LOG_EACH_MESSAGE', false),
    logIntervalMs: number('STATS_INTERVAL_MS', 30000, 1000, 3600000),
    retries: number('MAX_RETRIES', 5, 0, 10),
    backoffMs: number('RETRY_BASE_MS', 500, 100, 10000),
    kafka: {
      brokers,
      clientId: value('KAFKA_CLIENT_ID', 'cdc-simulator'),
      topic,
      eventFormat,
      partitions: number('KAFKA_PARTITIONS', 1, 1, 100),
    },
    rabbit: {
      hostname: value('RABBITMQ_HOST', 'localhost'),
      port: number('RABBITMQ_PORT', 5672, 1, 65535),
      username: value('RABBITMQ_USERNAME', 'simulator'),
      password: value('RABBITMQ_PASSWORD', 'change_me'),
      exchange: value('RABBITMQ_EXCHANGE', 'banking.exchange'),
      queue: value('RABBITMQ_QUEUE', 'banking.transactions'),
      routingKey: value('RABBITMQ_ROUTING_KEY', 'banking.transactions'),
    },
  } as const;
}

export type Settings = ReturnType<typeof parseSettings>;
export const SETTINGS = Symbol('SETTINGS');
