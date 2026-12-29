import { Logger } from '@nestjs/common';
import { parseSettings } from '../config/settings';
import type { TransactionEvent } from '../transaction/transaction';
import { TransactionEventMapper } from '../transaction/transaction-event.mapper';
import { TransactionGeneratorService } from '../transaction/transaction-generator.service';
import { TransactionStoreService } from '../transaction/transaction-store.service';
import { SimulatorStatisticsService } from './simulator-statistics.service';
import { SimulatorService } from './simulator.service';

function fixture(env: Record<string, string> = {}) {
  const config = parseSettings(env);
  const broker = {
    connected: false,
    connect: jest.fn(() => {
      broker.connected = true;
      return Promise.resolve();
    }),
    disconnect: jest.fn(() => {
      broker.connected = false;
      return Promise.resolve();
    }),
    publish: jest
      .fn<Promise<void>, [readonly TransactionEvent[]]>()
      .mockResolvedValue(undefined),
  };
  const store = new TransactionStoreService(
    config,
    new TransactionGeneratorService(),
    new TransactionEventMapper(),
  );
  const service = new SimulatorService(
    config,
    broker,
    store,
    new SimulatorStatisticsService(),
  );
  return { service, broker };
}

describe('simulator scheduler and statistics', () => {
  beforeEach(() => {
    jest.useFakeTimers();
    Logger.overrideLogger(false);
  });
  afterEach(() => {
    jest.useRealTimers();
    Logger.overrideLogger(['error', 'warn', 'log']);
  });

  it('respects disabled startup and repeated start/stop', async () => {
    const { service, broker } = fixture({ SIMULATOR_ENABLED: 'false' });
    service.onApplicationBootstrap();
    expect(service.status().running).toBe(false);
    service.start();
    service.start();
    await jest.advanceTimersByTimeAsync(2100);
    expect(broker.connect).toHaveBeenCalledTimes(1);
    expect(broker.publish).toHaveBeenCalledTimes(3);
    await service.stop();
    await service.stop();
    await jest.advanceTimersByTimeAsync(2000);
    expect(broker.publish).toHaveBeenCalledTimes(3);
    expect(broker.disconnect).toHaveBeenCalledTimes(1);
    expect(jest.getTimerCount()).toBe(0);
  });

  it.each([1, 10, 100, 500, 1000])(
    'budgets %i total events per second across operations',
    async (rate) => {
      const { service } = fixture({
        EVENTS_PER_SECOND: String(rate),
        UPDATE_DELAY_MS: '0',
        DELETE_PROBABILITY: '1',
      });
      service.onApplicationBootstrap();
      await jest.advanceTimersByTimeAsync(2999);
      expect(service.statistics()).toMatchObject({
        total_generated: 3 * rate,
        total_published: 3 * rate,
        total_insert: rate,
        total_update: rate,
        total_delete: rate,
        total_pending: 0,
        total_failed: 0,
        active_transactions: 0,
      });
      await service.stop();
      await jest.advanceTimersByTimeAsync(11000);
      expect(service.statistics().actual_events_per_second).toBe(0);
    },
  );

  it('limits unconfirmed work to one batch and drains a pending publish on stop', async () => {
    const { service, broker } = fixture({ EVENTS_PER_SECOND: '1000' });
    let ack!: () => void;
    broker.publish.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          ack = resolve;
        }),
    );
    service.start();
    await jest.advanceTimersByTimeAsync(20000);
    expect(broker.publish).toHaveBeenCalledTimes(1);
    expect(service.statistics()).toMatchObject({
      total_pending: 20,
      total_published: 0,
      active_transactions: 0,
    });
    const stopping = service.stop();
    expect(() => service.start()).toThrow('stopping');
    ack();
    await stopping;
    expect(service.statistics()).toMatchObject({
      running: false,
      total_published: 20,
      total_pending: 0,
      active_transactions: 20,
    });
  });

  it('retries the identical batch with backoff, pauses, and resumes without losing state', async () => {
    const { service, broker } = fixture({
      MAX_RETRIES: '2',
      RETRY_BASE_MS: '100',
    });
    broker.publish.mockRejectedValue(new Error('nack'));
    service.start();
    await jest.advanceTimersByTimeAsync(299);
    expect(broker.publish).toHaveBeenCalledTimes(2);
    await jest.advanceTimersByTimeAsync(1);
    expect(service.statistics()).toMatchObject({
      state: 'paused',
      total_generated: 1,
      total_pending: 1,
      total_failed: 3,
      active_transactions: 0,
    });
    broker.publish.mockResolvedValue(undefined);
    service.start();
    await jest.advanceTimersByTimeAsync(0);
    expect(broker.publish).toHaveBeenCalledTimes(4);
    for (const [batch] of broker.publish.mock.calls)
      expect(batch).toBe(broker.publish.mock.calls[0][0]);
    expect(service.statistics()).toMatchObject({
      total_generated: 1,
      total_published: 1,
      total_pending: 0,
      active_transactions: 1,
    });
    await service.stop();
  });

  it('cancels a connection backoff on shutdown and prevents future starts', async () => {
    const { service, broker } = fixture();
    broker.connect.mockRejectedValue(new Error('offline'));
    service.start();
    await jest.advanceTimersByTimeAsync(1);
    expect(service.status().state).toBe('retrying');
    await service.beforeApplicationShutdown();
    expect(broker.publish).not.toHaveBeenCalled();
    expect(service.statistics().total_pending).toBe(1);
    expect(() => service.start()).toThrow('stopping');
  });
});
