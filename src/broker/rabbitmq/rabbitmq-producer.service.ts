import { Logger } from '@nestjs/common';
import {
  connect,
  type ChannelModel,
  type ConfirmChannel,
  type Message,
} from 'amqplib';
import { once } from 'node:events';
import type { Settings } from '../../config/settings';
import type { TransactionEvent } from '../../transaction/transaction';
import type { TransactionEventMapper } from '../../transaction/transaction-event.mapper';
import type { MessageBroker } from '../message-broker';

async function withTimeout<T>(operation: Promise<T>, ms: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      operation,
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`RabbitMQ timeout after ${ms}ms`)),
          ms,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export class RabbitMQProducerService implements MessageBroker {
  private readonly logger = new Logger(RabbitMQProducerService.name);
  private connection?: ChannelModel;
  private socket?: AbortController;
  private channel?: ConfirmChannel;
  connected = false;

  constructor(
    private readonly config: Settings['rabbit'],
    private readonly mapper: TransactionEventMapper,
  ) {}

  async connect() {
    const { hostname, port, username, password, exchange, queue, routingKey } =
      this.config;
    if (this.connection) await this.disconnect();
    this.socket = new AbortController();
    const connection = await connect(
      { hostname, port, username, password, heartbeat: 10 },
      { timeout: 5000, signal: this.socket.signal },
    );
    this.connection = connection;
    const closed = () => {
      if (this.connection === connection) {
        this.connected = false;
        this.logger.warn('RabbitMQ connection or channel closed');
      }
    };
    const onError = (error: Error) => this.logger.error(error.message);
    connection.on('error', onError).once('close', () => {
      closed();
      if (this.connection === connection) this.connection = undefined;
    });
    const channel = await withTimeout(connection.createConfirmChannel(), 10000);
    this.channel = channel;
    channel.on('error', onError).once('close', closed);
    await withTimeout(
      Promise.all([
        channel.assertExchange(exchange, 'direct', { durable: true }),
        channel.assertQueue(queue, { durable: true }),
        channel.bindQueue(queue, exchange, routingKey),
      ]),
      10000,
    );
    this.connected = true;
    this.logger.log(`Connected to RabbitMQ queue ${queue}`);
  }

  async publish(events: readonly TransactionEvent[]) {
    const channel = this.channel;
    if (!channel || !this.connected)
      throw new Error('RabbitMQ is disconnected');
    const { exchange, routingKey } = this.config;
    let returned: string | undefined;
    // Basic.Return precedes the matching publisher confirm for mandatory messages.
    const onReturn = (message: Message) => {
      returned = String(message.properties.messageId ?? 'unknown');
    };
    channel.on('return', onReturn);
    try {
      let index = 0;
      while (index < events.length) {
        let writable = true;
        while (index < events.length && writable) {
          const event = events[index++];
          writable = channel.publish(
            exchange,
            routingKey,
            Buffer.from(this.mapper.serialize(event)),
            {
              persistent: true,
              mandatory: true,
              messageId: event.event_id,
              contentType: 'application/json',
            },
          );
        }
        // Register waitForConfirms synchronously, before yielding to any ACK/NACK.
        const drain = writable ? Promise.resolve() : once(channel, 'drain');
        await withTimeout(
          Promise.all([channel.waitForConfirms(), drain]),
          10000,
        );
        if (returned !== undefined)
          throw new Error(`RabbitMQ unroutable message ${returned}`);
      }
    } finally {
      channel.off('return', onReturn);
    }
  }

  async disconnect() {
    const connection = this.connection;
    this.connected = false;
    this.channel = undefined;
    this.connection = undefined;
    try {
      if (connection) {
        await withTimeout(connection.close(), 5000);
        this.logger.log('Disconnected from RabbitMQ');
      }
    } catch (error) {
      this.socket?.abort();
      throw error;
    } finally {
      this.socket = undefined;
    }
  }
}
