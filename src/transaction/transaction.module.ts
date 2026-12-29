import { Module } from '@nestjs/common';
import { TransactionEventMapper } from './transaction-event.mapper';
import { TransactionGeneratorService } from './transaction-generator.service';
import { TransactionStoreService } from './transaction-store.service';

@Module({
  providers: [
    TransactionGeneratorService,
    TransactionStoreService,
    TransactionEventMapper,
  ],
  exports: [TransactionStoreService, TransactionEventMapper],
})
export class TransactionModule {}
