import type { TransactionEvent } from '../transaction/transaction';

export const MESSAGE_BROKER = Symbol('MESSAGE_BROKER');

export interface MessageBroker {
  readonly connected: boolean;
  connect(): Promise<void>;
  // Resolves only after all records are confirmed. A rejection may mean partial delivery.
  publish(events: readonly TransactionEvent[]): Promise<void>;
  disconnect(): Promise<void>;
}
