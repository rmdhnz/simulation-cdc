import { parseSettings } from '../config/settings';
import { transactionKey } from './transaction';
import { TransactionEventMapper } from './transaction-event.mapper';
import { TransactionGeneratorService } from './transaction-generator.service';
import { TransactionStoreService } from './transaction-store.service';

const generator = new TransactionGeneratorService();
const mapper = new TransactionEventMapper();

describe('transaction generator and event mapper', () => {
  it('generates pending transactions with integer IDR amounts and UTC timestamps', () => {
    const time = new Date().toISOString();
    const ids = new Set<string>();
    for (let i = 0; i < 100; i++) {
      const row = generator.create(time);
      expect(row).toMatchObject({
        currency: 'IDR',
        status: 'PENDING',
        created_at: time,
        updated_at: time,
      });
      expect(row.transaction_id).toMatch(
        /^[\da-f]{8}-[\da-f]{4}-4[\da-f]{3}-[89ab][\da-f]{3}-[\da-f]{12}$/,
      );
      expect(Number.isSafeInteger(row.amount)).toBe(true);
      expect(row.amount).toBeGreaterThan(0);
      expect(row.account_number).toMatch(/^\d{10}$/);
      if (row.transaction_type === 'TRANSFER')
        expect(row.destination_account_number).toMatch(/^\d{10}$/);
      else expect(row.destination_account_number).toBeNull();
      ids.add(row.transaction_id);
    }
    expect(ids.size).toBe(100);
  });

  it('serializes complete immutable snapshots and a stable key, including DELETE', () => {
    const row = generator.create('2026-12-28T00:00:00.000Z');
    const updated = generator.finalize(row, '2026-12-28T00:00:05.000Z');
    const events = [
      mapper.insert(row),
      mapper.update(row, updated),
      mapper.delete(updated, '2026-12-28T00:00:06.000Z'),
    ];
    expect(row.status).toBe('PENDING');
    expect(['SUCCESS', 'FAILED', 'CANCELLED']).toContain(updated.status);
    expect(new Set(events.map((e) => e.event_id)).size).toBe(3);
    expect(
      events.map((e) => JSON.parse(mapper.serialize(e)) as unknown),
    ).toMatchObject([
      { operation: 'INSERT', sequence: 1, before: null, after: row },
      { operation: 'UPDATE', sequence: 2, before: row, after: updated },
      { operation: 'DELETE', sequence: 3, before: updated, after: null },
    ]);
    for (const e of events) {
      expect(transactionKey(e)).toBe(row.transaction_id);
      expect(e.table).toBe('transactions');
      expect(mapper.serialize(e)).toBe(JSON.stringify(e));
    }
  });
});

describe('transaction store', () => {
  beforeEach(() => {
    jest.useFakeTimers();
  });
  afterEach(() => {
    jest.useRealTimers();
  });

  it('bounds state and schedules the next operation only after commit', () => {
    const store = new TransactionStoreService(
      parseSettings({ MAX_ACTIVE_TRANSACTIONS: '1', DELETE_PROBABILITY: '1' }),
      generator,
      mapper,
    );
    const inserts = store.prepare(20);
    expect(inserts).toHaveLength(1);
    expect(store.size).toBe(0);
    jest.advanceTimersByTime(5000);
    store.commit(inserts);
    jest.advanceTimersByTime(4999);
    expect(store.prepare(20)).toHaveLength(0);
    jest.advanceTimersByTime(1);
    const updates = store.prepare(20);
    expect(updates).toHaveLength(1);
    expect(updates[0].before).toEqual(inserts[0].after);
    store.commit(updates);
    const deletes = store.prepare(20);
    expect(deletes[0]).toMatchObject({
      operation: 'DELETE',
      before: updates[0].after,
      after: null,
      sequence: 3,
    });
    expect(store.size).toBe(1);
    store.commit(deletes);
    expect(store.size).toBe(0);
    expect(store.prepare(1)[0].operation).toBe('INSERT');
  });

  it('releases finalized rows without emitting unwanted deletes', () => {
    const store = new TransactionStoreService(
      parseSettings({ UPDATE_DELAY_MS: '0', DELETE_PROBABILITY: '0' }),
      generator,
      mapper,
    );
    store.commit(store.prepare(3));
    const updates = store.prepare(3);
    expect(new Set(updates.map(transactionKey)).size).toBe(3);
    store.commit(updates);
    expect(store.size).toBe(0);
  });
});
