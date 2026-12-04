import { Injectable } from '@nestjs/common';
import { errorMessage } from '../common/errors.js';
import { DatabaseService } from '../database/database.service.js';
import { JobsService } from '../jobs/jobs.service.js';
import { OrdersService } from '../orders/orders.service.js';
import { StorageService } from '../storage/storage.service.js';
import { WorkerService } from '../worker/worker.service.js';

const CHECK_TIMEOUT_MS = 3_000;

export interface DependencyCheck {
  name: string;
  status: 'up' | 'down';
  latencyMs: number;
  error?: string;
}

// Give up if a check takes longer than the given time
function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`Timed out after ${timeoutMs} ms`)), timeoutMs);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

@Injectable()
export class HealthService {
  constructor(
    private readonly database: DatabaseService,
    private readonly storageService: StorageService,
    private readonly jobsService: JobsService,
    private readonly ordersService: OrdersService,
    private readonly workerService: WorkerService,
  ) {}

  // Check that the meta DB, every shard and GCS are reachable
  async check() {
    const checks = await Promise.all([
      this.probe('meta-db', () => this.database.metaPool.query('SELECT 1')),
      ...this.database.shards.map((shard) =>
        this.probe(`shard-${shard.index}`, () => shard.pool.query('SELECT 1')),
      ),
      this.probe('gcs', () => this.storageService.healthCheck()),
    ]);

    const healthy = checks.every((check) => check.status === 'up');
    return {
      status: healthy ? 'ok' : 'degraded',
      uptimeSeconds: Math.round(process.uptime()),
      checks,
    };
  }

  // Collect stats: jobs by status, orders per shard, memory and worker counters
  async metrics() {
    const [jobsByStatus, ordersPerShard] = await Promise.all([
      this.jobsService.countByStatus(),
      this.ordersService.countPerShard(),
    ]);

    return {
      uptimeSeconds: Math.round(process.uptime()),
      memoryRssMb: Math.round(process.memoryUsage().rss / 1024 / 1024),
      jobsByStatus,
      ordersPerShard,
      totalOrders: ordersPerShard.reduce((sum, shard) => sum + shard.orders, 0),
      worker: this.workerService.getMetrics(),
    };
  }

  // Run one health check and measure how long it took
  private async probe(name: string, check: () => Promise<unknown>): Promise<DependencyCheck> {
    const startedAt = performance.now();
    try {
      await withTimeout(check(), CHECK_TIMEOUT_MS);
      return { name, status: 'up', latencyMs: Math.round(performance.now() - startedAt) };
    } catch (error) {
      return {
        name,
        status: 'down',
        latencyMs: Math.round(performance.now() - startedAt),
        error: errorMessage(error),
      };
    }
  }
}
