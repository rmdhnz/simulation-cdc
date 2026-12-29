import { Injectable } from '@nestjs/common';
import type { TransactionEvent } from '../transaction/transaction';

@Injectable()
export class SimulatorStatisticsService {
  private readonly started = performance.now();
  private readonly operations = { INSERT: 0, UPDATE: 0, DELETE: 0 };
  private generated = 0;
  private published = 0;
  private failed = 0;
  private readonly recent = new Map<number, number>();

  recordGenerated(count: number) {
    this.generated += count;
  }

  recordFailure() {
    this.failed++;
  }

  recordPublished(events: readonly TransactionEvent[]) {
    for (const event of events) this.operations[event.operation]++;
    this.published += events.length;
    const bucket = this.trimWindow();
    this.recent.set(bucket, (this.recent.get(bucket) ?? 0) + events.length);
  }

  private trimWindow() {
    const bucket = Math.floor(performance.now() / 100);
    for (const key of this.recent.keys()) {
      if (key > bucket - 100) break;
      this.recent.delete(key);
    }
    return bucket;
  }

  snapshot() {
    this.trimWindow();
    const uptime = (performance.now() - this.started) / 1000;
    const recent = [...this.recent.values()].reduce((total, n) => total + n, 0);
    return {
      uptime_seconds: Math.floor(uptime),
      actual_events_per_second: Number(
        (recent / Math.max(1, Math.min(10, uptime))).toFixed(2),
      ),
      total_generated: this.generated,
      total_published: this.published,
      total_failed: this.failed,
      total_pending: this.generated - this.published,
      total_insert: this.operations.INSERT,
      total_update: this.operations.UPDATE,
      total_delete: this.operations.DELETE,
    };
  }
}
