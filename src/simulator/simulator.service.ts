import {
  ConflictException,
  Inject,
  Injectable,
  Logger,
  OnApplicationBootstrap,
  BeforeApplicationShutdown,
} from '@nestjs/common';
import { MESSAGE_BROKER, type MessageBroker } from '../broker/message-broker';
import { SETTINGS, type Settings } from '../config/settings';
import {
  transactionKey,
  type TransactionEvent,
} from '../transaction/transaction';
import { TransactionStoreService } from '../transaction/transaction-store.service';
import { SimulatorStatisticsService } from './simulator-statistics.service';

type Phase = 'stopped' | 'running' | 'retrying' | 'stopping' | 'paused';

function wait(ms: number, signal: AbortSignal) {
  return new Promise<void>((resolve) => {
    function finish() {
      clearTimeout(timer);
      signal.removeEventListener('abort', finish);
      resolve();
    }
    const timer = setTimeout(finish, ms);
    signal.addEventListener('abort', finish, { once: true });
  });
}

@Injectable()
export class SimulatorService
  implements OnApplicationBootstrap, BeforeApplicationShutdown
{
  private readonly logger = new Logger(SimulatorService.name);
  private phase: Phase = 'stopped';
  private task?: Promise<void>;
  private controller?: AbortController;
  private statsTimer?: NodeJS.Timeout;
  private pending: TransactionEvent[] = [];
  private shuttingDown = false;

  constructor(
    @Inject(SETTINGS) private readonly config: Settings,
    @Inject(MESSAGE_BROKER) private readonly broker: MessageBroker,
    private readonly store: TransactionStoreService,
    private readonly counters: SimulatorStatisticsService,
  ) {}

  onApplicationBootstrap() {
    if (this.config.enabled) this.start();
  }

  start() {
    if (this.shuttingDown || this.phase === 'stopping')
      throw new ConflictException('Simulator is stopping');
    if (this.task) return this.status();
    this.controller = new AbortController();
    this.phase = 'running';
    this.statsTimer = setInterval(
      () => this.logger.log(this.statistics()),
      this.config.logIntervalMs,
    );
    this.logger.log(
      `Started with ${this.config.broker} at ${this.config.rate} events/sec`,
    );
    this.task = this.run(this.controller.signal);
    return this.status();
  }

  async stop() {
    if (this.task) {
      this.phase = 'stopping';
      this.controller?.abort();
      await this.task;
    }
    this.phase = 'stopped';
    return this.status();
  }

  async beforeApplicationShutdown() {
    this.shuttingDown = true;
    await this.stop();
    if (this.pending.length)
      this.logger.error(
        `Shutdown with ${this.pending.length} unconfirmed events in memory: ${this.pending.map((e) => e.event_id).join(',')}`,
      );
  }

  status() {
    return {
      running: this.phase === 'running' || this.phase === 'retrying',
      state: this.phase,
      broker: this.config.broker,
      connected: this.broker.connected,
      configured_events_per_second: this.config.rate,
      active_transactions: this.store.size,
    };
  }

  statistics() {
    return { ...this.status(), ...this.counters.snapshot() };
  }

  private async run(signal: AbortSignal) {
    // One batch per slot, up to 20 records. Missed slots do not accumulate.
    const batchSize = Math.ceil(this.config.rate / 50);
    const interval = (batchSize * 1000) / this.config.rate;
    let next = performance.now();
    try {
      while (!signal.aborted) {
        const remaining = Math.ceil(next - performance.now());
        if (remaining > 0) await wait(remaining, signal);
        if (signal.aborted) break;
        if (!this.pending.length) {
          this.pending = this.store.prepare(batchSize);
          this.counters.recordGenerated(this.pending.length);
        }
        if (this.pending.length && !(await this.deliver(signal))) break;
        next += interval;
        if (next < performance.now()) next = performance.now();
      }
    } catch (error) {
      this.logger.error(`Scheduler error: ${String(error)}`);
    } finally {
      clearInterval(this.statsTimer);
      await this.disconnect();
      this.phase = signal.aborted ? 'stopped' : 'paused';
      this.task = undefined;
      this.logger.log(
        `Simulator ${this.phase}, pending=${this.pending.length}`,
      );
    }
  }

  private async deliver(signal: AbortSignal) {
    for (let attempt = 0; attempt <= this.config.retries; attempt++) {
      if (attempt > 0) {
        const delay = Math.min(
          10000,
          this.config.backoffMs * 2 ** (attempt - 1),
        );
        this.phase = 'retrying';
        this.logger.warn(
          `Reconnection attempt ${attempt}/${this.config.retries} in ${delay}ms`,
        );
        await wait(delay, signal);
      }
      if (signal.aborted) return false;
      try {
        if (!this.broker.connected) await this.broker.connect();
        if (signal.aborted) return false;
        await this.broker.publish(this.pending);
      } catch (error) {
        this.counters.recordFailure();
        this.logger.error(
          `Publish failed for batch starting at ${this.pending[0].event_id}: ${String(error)}`,
        );
        await this.disconnect();
        if (signal.aborted) return false;
        continue;
      }

      this.store.commit(this.pending);
      this.counters.recordPublished(this.pending);
      if (this.config.logMessages) {
        for (const event of this.pending)
          this.logger.log(
            `${event.operation} id=${event.event_id} key=${transactionKey(event)} sequence=${event.sequence}`,
          );
      }
      this.pending = [];
      if (!signal.aborted) this.phase = 'running';
      return true;
    }
    this.logger.error(
      'Retry limit reached. Pending batch retained. Resume with POST /simulator/start.',
    );
    return false;
  }

  private async disconnect() {
    try {
      await this.broker.disconnect();
    } catch (error) {
      this.logger.warn(`Disconnect failed: ${String(error)}`);
    }
  }
}
