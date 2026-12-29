import { Inject, Injectable } from '@nestjs/common';
import { SETTINGS, type Settings } from '../config/settings';
import type { Transaction, TransactionEvent } from './transaction';
import { TransactionEventMapper } from './transaction-event.mapper';
import { TransactionGeneratorService } from './transaction-generator.service';

@Injectable()
export class TransactionStoreService {
  // Map insertion order is the order of acknowledgment. All rows have the same delay.
  private readonly updates = new Map<
    string,
    { row: Transaction; due: number }
  >();
  private readonly deletes = new Map<string, Transaction>();

  constructor(
    @Inject(SETTINGS) private readonly config: Settings,
    private readonly generator: TransactionGeneratorService,
    private readonly mapper: TransactionEventMapper,
  ) {}

  get size() {
    return this.updates.size + this.deletes.size;
  }

  // The scheduler owns exactly one outstanding batch. Preparing it never mutates the store.
  prepare(limit: number): TransactionEvent[] {
    const events: TransactionEvent[] = [];
    const now = performance.now();
    const time = new Date().toISOString();
    for (const row of this.deletes.values()) {
      if (events.length === limit) break;
      events.push(this.mapper.delete(row, time));
    }
    for (const { row, due } of this.updates.values()) {
      if (events.length === limit || due > now) break;
      events.push(this.mapper.update(row, this.generator.finalize(row, time)));
    }
    const inserts = Math.min(
      limit - events.length,
      this.config.capacity - this.size,
    );
    for (let i = 0; i < inserts; i++)
      events.push(this.mapper.insert(this.generator.create(time)));
    return events;
  }

  commit(events: readonly TransactionEvent[]) {
    const due = performance.now() + this.config.delayMs;
    for (const event of events) {
      switch (event.operation) {
        case 'INSERT':
          this.updates.set(event.after.transaction_id, {
            row: event.after,
            due,
          });
          break;
        case 'UPDATE':
          this.updates.delete(event.before.transaction_id);
          if (Math.random() < this.config.deleteProbability)
            this.deletes.set(event.after.transaction_id, event.after);
          break;
        case 'DELETE':
          this.deletes.delete(event.before.transaction_id);
          break;
      }
    }
  }
}
