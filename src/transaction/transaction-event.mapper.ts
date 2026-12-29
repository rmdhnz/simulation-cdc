import { Injectable } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import type { Transaction, TransactionEvent } from './transaction';

const debeziumOperations = { INSERT: 'c', UPDATE: 'u', DELETE: 'd' } as const;

@Injectable()
export class TransactionEventMapper {
  private envelope(time: string) {
    return {
      event_id: randomUUID(),
      table: 'transactions' as const,
      event_time: time,
    };
  }

  insert(after: Transaction): TransactionEvent {
    return {
      ...this.envelope(after.created_at),
      operation: 'INSERT',
      sequence: 1,
      before: null,
      after,
    };
  }

  update(before: Transaction, after: Transaction): TransactionEvent {
    return {
      ...this.envelope(after.updated_at),
      operation: 'UPDATE',
      sequence: 2,
      before,
      after,
    };
  }

  delete(before: Transaction, time: string): TransactionEvent {
    return {
      ...this.envelope(time),
      operation: 'DELETE',
      sequence: 3,
      before,
      after: null,
    };
  }

  serialize(event: TransactionEvent): string {
    return JSON.stringify(event);
  }

  serializeDebezium(event: TransactionEvent): string {
    return JSON.stringify({
      op: debeziumOperations[event.operation],
      before: event.before,
      after: event.after,
      source: { table: event.table },
      ts_ms: Date.parse(event.event_time),
      event_id: event.event_id,
      sequence: event.sequence,
    });
  }
}
