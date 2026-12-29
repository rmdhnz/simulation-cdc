import { parseSettings } from './settings';

describe('configuration', () => {
  it('parses settings without converting false to true', () => {
    expect(
      parseSettings({
        SIMULATOR_ENABLED: 'false',
        KAFKA_BROKERS: 'a:9092, b:9093',
      }),
    ).toMatchObject({
      enabled: false,
      rate: 1,
      broker: 'kafka',
      kafka: { brokers: ['a:9092', 'b:9093'] },
    });
  });
  it.each([
    ['EVENTS_PER_SECOND', '1001'],
    ['EVENTS_PER_SECOND', '0'],
    ['EVENTS_PER_SECOND', '1.5'],
    ['MESSAGE_BROKER', 'both'],
    ['KAFKA_BROKERS', 'kafka'],
    ['KAFKA_EVENT_FORMAT', 'json'],
    ['RABBITMQ_PORT', '65536'],
    ['DELETE_PROBABILITY', '1.1'],
    ['MAX_ACTIVE_TRANSACTIONS', '0'],
    ['LOG_EACH_MESSAGE', 'no'],
    ['UPDATE_DELAY_MS', '-1'],
    ['MAX_RETRIES', '-2'],
  ])('rejects %s=%s', (key, value) => {
    expect(() => parseSettings({ [key]: value })).toThrow(key);
  });
});
