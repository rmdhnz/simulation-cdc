import { Injectable } from '@nestjs/common';
import { randomInt, randomUUID } from 'node:crypto';
import { transactionTypes, type Transaction } from './transaction';

const descriptions = {
  TRANSFER: 'Fund transfer',
  DEPOSIT: 'Cash deposit',
  WITHDRAWAL: 'ATM withdrawal',
  PAYMENT: 'Bill payment',
};

@Injectable()
export class TransactionGeneratorService {
  create(time: string): Transaction {
    const type = transactionTypes[randomInt(transactionTypes.length)];
    const account = randomInt(1000000000, 2000000000);
    return {
      transaction_id: randomUUID(),
      account_number: String(account),
      destination_account_number:
        type === 'TRANSFER' ? String(randomInt(2000000000, 3000000000)) : null,
      transaction_type: type,
      amount: randomInt(1, 10001) * 1000,
      currency: 'IDR',
      status: 'PENDING',
      description: descriptions[type],
      created_at: time,
      updated_at: time,
    };
  }

  finalize(row: Transaction, time: string): Transaction {
    const roll = randomInt(100);
    return {
      ...row,
      status: roll < 85 ? 'SUCCESS' : roll < 95 ? 'FAILED' : 'CANCELLED',
      updated_at: time,
    };
  }
}
