import { Logger } from '@nestjs/common';
import { EventEmitter } from 'node:events';
import { parseSettings } from '../config/settings';
import { TransactionEventMapper } from '../transaction/transaction-event.mapper';
import { TransactionGeneratorService } from '../transaction/transaction-generator.service';
import { createBroker } from './broker.module';
import { KafkaProducerService } from './kafka/kafka-producer.service';
import { RabbitMQProducerService } from './rabbitmq/rabbitmq-producer.service';

const mockAdmin = {
  connect: jest.fn(),
  createTopics: jest.fn(),
  disconnect: jest.fn(),
};
const mockProducer = {
  connect: jest.fn(),
  send: jest.fn(),
  disconnect: jest.fn(),
};
const mockKafka = jest.fn(() => ({
  admin: () => mockAdmin,
  producer: () => mockProducer,
}));
const mockConnect = jest.fn();

jest.mock(
  'kafkajs',
  () => ({
    Kafka: jest.fn(() => mockKafka()),
    Partitioners: { DefaultPartitioner: jest.fn() },
  }),
  { virtual: true },
);
jest.mock('amqplib', () => ({ connect: () => mockConnect() as unknown }));

const mapper = new TransactionEventMapper();
const row = new TransactionGeneratorService().create(new Date().toISOString());
const event = mapper.insert(row);

function rabbitFixture() {
  const channel = Object.assign(new EventEmitter(), {
    assertExchange: jest.fn(),
    assertQueue: jest.fn(),
    bindQueue: jest.fn(),
    publish: jest.fn().mockReturnValue(true),
    waitForConfirms: jest.fn<Promise<void>, []>().mockResolvedValue(undefined),
  });
  const connection = Object.assign(new EventEmitter(), {
    createConfirmChannel: () => Promise.resolve(channel),
    close: () => Promise.resolve(),
  });
  mockConnect.mockResolvedValue(connection);
  const broker = createBroker(
    parseSettings({ MESSAGE_BROKER: 'rabbitmq' }),
    mapper,
  );
  return { broker, channel };
}

describe('broker selection and protocol options', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    Logger.overrideLogger(false);
  });
  afterEach(() => {
    Logger.overrideLogger(['log', 'warn', 'error']);
  });

  it('only initializes Kafka and keys deletes by the last row', async () => {
    const broker = createBroker(parseSettings({}), mapper);
    expect(broker).toBeInstanceOf(KafkaProducerService);
    await broker.connect();
    expect(mockConnect).not.toHaveBeenCalled();
    expect(mockAdmin.createTopics).toHaveBeenCalledWith(
      expect.objectContaining({
        topics: [
          {
            topic: 'banking.transactions',
            numPartitions: 1,
            replicationFactor: 1,
          },
        ],
      }),
    );
    const deletion = mapper.delete(row, new Date().toISOString());
    await broker.publish([deletion]);
    expect(mockProducer.send).toHaveBeenCalledWith(
      expect.objectContaining({
        acks: -1,
        topic: 'banking.transactions',
        messages: [
          { key: row.transaction_id, value: JSON.stringify(deletion) },
        ],
      }),
    );
    await broker.disconnect();
    expect(mockProducer.disconnect).toHaveBeenCalledTimes(1);
  });

  it('publishes every CDC operation with a Debezium envelope when configured', async () => {
    const broker = createBroker(
      parseSettings({
        KAFKA_EVENT_FORMAT: 'debezium',
        KAFKA_TOPIC: 'banking.transactions.cdc',
      }),
      mapper,
    );
    const updated = { ...row, status: 'SUCCESS' as const };
    const update = mapper.update(row, updated);
    const deletion = mapper.delete(updated, new Date().toISOString());
    await broker.connect();
    await broker.publish([event, update, deletion]);
    expect(mockProducer.send).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: 'banking.transactions.cdc',
        messages: [
          { key: row.transaction_id, value: mapper.serializeDebezium(event) },
          { key: row.transaction_id, value: mapper.serializeDebezium(update) },
          {
            key: row.transaction_id,
            value: mapper.serializeDebezium(deletion),
          },
        ],
      }),
    );
    const documents = [event, update, deletion].map(
      (change) => JSON.parse(mapper.serializeDebezium(change)) as unknown,
    );
    expect(documents).toEqual([
      {
        op: 'c',
        before: null,
        after: row,
        source: { table: 'transactions' },
        ts_ms: Date.parse(event.event_time),
        event_id: event.event_id,
        sequence: 1,
      },
      expect.objectContaining({ op: 'u', before: row, after: updated }),
      expect.objectContaining({ op: 'd', before: updated, after: null }),
    ]);
    await broker.disconnect();
  });

  it('only initializes RabbitMQ, declares durable topology, and awaits confirms', async () => {
    const { broker, channel } = rabbitFixture();
    expect(broker).toBeInstanceOf(RabbitMQProducerService);
    await broker.connect();
    expect(mockKafka).not.toHaveBeenCalled();
    expect(channel.assertExchange).toHaveBeenCalledWith(
      'banking.exchange',
      'direct',
      { durable: true },
    );
    expect(channel.assertQueue).toHaveBeenCalledWith('banking.transactions', {
      durable: true,
    });
    expect(channel.bindQueue).toHaveBeenCalledWith(
      'banking.transactions',
      'banking.exchange',
      'banking.transactions',
    );
    channel.waitForConfirms.mockRejectedValueOnce(new Error('nack'));
    await expect(broker.publish([event])).rejects.toThrow('nack');
    expect(channel.publish).toHaveBeenCalledWith(
      'banking.exchange',
      'banking.transactions',
      Buffer.from(JSON.stringify(event)),
      expect.objectContaining({
        persistent: true,
        mandatory: true,
        messageId: event.event_id,
      }),
    );
    await broker.disconnect();
  });

  it('rejects a returned message even with a positive confirm', async () => {
    const { broker, channel } = rabbitFixture();
    await broker.connect();
    const publishing = broker.publish([event]);
    channel.emit('return', { properties: { messageId: event.event_id } });
    await expect(publishing).rejects.toThrow(event.event_id);
    expect(channel.listenerCount('return')).toBe(0);
    await broker.disconnect();
  });

  it('stops writing until drain when the RabbitMQ buffer fills', async () => {
    const { broker, channel } = rabbitFixture();
    await broker.connect();
    channel.publish.mockReturnValueOnce(false);
    const publishing = broker.publish([event, mapper.insert(row)]);
    expect(channel.publish).toHaveBeenCalledTimes(1);
    channel.emit('drain');
    await publishing;
    expect(channel.publish).toHaveBeenCalledTimes(2);
    expect(channel.waitForConfirms).toHaveBeenCalledTimes(2);
    await broker.disconnect();
  });
});
