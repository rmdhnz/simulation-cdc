import { Logger } from '@nestjs/common';
import { Kafka, Partitioners, type Producer } from 'kafkajs';
import type { Settings } from '../../config/settings';
import {
  transactionKey,
  type TransactionEvent,
} from '../../transaction/transaction';
import type { TransactionEventMapper } from '../../transaction/transaction-event.mapper';
import type { MessageBroker } from '../message-broker';

export class KafkaProducerService implements MessageBroker {
  private readonly logger = new Logger(KafkaProducerService.name);
  private producer?: Producer;
  connected = false;

  constructor(
    private readonly config: Settings['kafka'],
    private readonly mapper: TransactionEventMapper,
  ) {}

  async connect() {
    const { brokers, clientId, topic, partitions } = this.config;
    const client = new Kafka({
      brokers,
      clientId,
      connectionTimeout: 5000,
      requestTimeout: 10000,
      enforceRequestTimeout: true,
      retry: { retries: 0 },
    });
    const admin = client.admin();
    try {
      await admin.connect();
      await admin.createTopics({
        topics: [{ topic, numPartitions: partitions, replicationFactor: 1 }],
        waitForLeaders: true,
        timeout: 10000,
      });
    } finally {
      await admin.disconnect();
    }
    this.producer = client.producer({
      allowAutoTopicCreation: false,
      maxInFlightRequests: 1,
      createPartitioner: Partitioners.DefaultPartitioner,
      retry: { retries: 0 },
    });
    await this.producer.connect();
    this.connected = true;
    this.logger.log(
      `Connected to Kafka topic ${topic} (format=${this.config.eventFormat})`,
    );
  }

  async publish(events: readonly TransactionEvent[]) {
    if (!this.producer || !this.connected)
      throw new Error('Kafka is disconnected');
    await this.producer.send({
      topic: this.config.topic,
      acks: -1,
      timeout: 10000,
      messages: events.map((event) => ({
        key: transactionKey(event),
        value:
          this.config.eventFormat === 'debezium'
            ? this.mapper.serializeDebezium(event)
            : this.mapper.serialize(event),
      })),
    });
  }

  async disconnect() {
    const producer = this.producer;
    this.connected = false;
    this.producer = undefined;
    if (producer) {
      await producer.disconnect();
      this.logger.log('Disconnected from Kafka');
    }
  }
}
