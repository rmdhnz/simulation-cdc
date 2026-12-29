import { Module } from '@nestjs/common';
import { SETTINGS, type Settings } from '../config/settings';
import { TransactionEventMapper } from '../transaction/transaction-event.mapper';
import { TransactionModule } from '../transaction/transaction.module';
import { KafkaProducerService } from './kafka/kafka-producer.service';
import { MESSAGE_BROKER, type MessageBroker } from './message-broker';
import { RabbitMQProducerService } from './rabbitmq/rabbitmq-producer.service';

export function createBroker(
  config: Settings,
  mapper: TransactionEventMapper,
): MessageBroker {
  return config.broker === 'kafka'
    ? new KafkaProducerService(config.kafka, mapper)
    : new RabbitMQProducerService(config.rabbit, mapper);
}

@Module({
  imports: [TransactionModule],
  providers: [
    {
      provide: MESSAGE_BROKER,
      inject: [SETTINGS, TransactionEventMapper],
      useFactory: createBroker,
    },
  ],
  exports: [MESSAGE_BROKER],
})
export class BrokerModule {}
