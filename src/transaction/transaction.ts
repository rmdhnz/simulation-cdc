export const transactionTypes = [
  'TRANSFER',
  'DEPOSIT',
  'WITHDRAWAL',
  'PAYMENT',
] as const;
export interface Transaction {
  readonly transaction_id: string;
  readonly account_number: string;
  readonly destination_account_number: string | null;
  readonly transaction_type: (typeof transactionTypes)[number];
  readonly amount: number;
  readonly currency: 'IDR';
  readonly status: 'PENDING' | 'SUCCESS' | 'FAILED' | 'CANCELLED';
  readonly description: string;
  readonly created_at: string;
  readonly updated_at: string;
}

export type TransactionEvent = {
  readonly event_id: string;
  readonly table: 'transactions';
  readonly event_time: string;
} & (
  | { operation: 'INSERT'; sequence: 1; before: null; after: Transaction }
  | {
      operation: 'UPDATE';
      sequence: 2;
      before: Transaction;
      after: Transaction;
    }
  | { operation: 'DELETE'; sequence: 3; before: Transaction; after: null }
);

export function transactionKey(event: TransactionEvent) {
  return (event.operation === 'DELETE' ? event.before : event.after)
    .transaction_id;
}
