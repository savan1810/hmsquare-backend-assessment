import { hostname } from 'node:os';
import { Inject, Injectable, type OnModuleDestroy } from '@nestjs/common';
import { InjectPinoLogger, PinoLogger } from 'nestjs-pino';
import { JobLockLostError, PermanentJobError, errorMessage } from '../common/errors.js';
import { exponentialBackoff } from '../common/retry.js';
import { APP_CONFIG, type AppConfig, type WorkerConfig } from '../config/configuration.js';
import { IngestionService } from '../ingestion/ingestion.service.js';
import type { JobStats, UploadJob } from '../jobs/dto/upload-job.dto.js';
import { JobsService } from '../jobs/jobs.service.js';

export interface WorkerMetrics {
  running: boolean;
  activeJobs: number;
  jobsCompleted: number;
  jobsRetried: number;
  jobsFailed: number;
  rowsProcessed: number;
}

@Injectable()
export class WorkerService implements OnModuleDestroy {
  private readonly settings: WorkerConfig;
  private readonly wakeUpCallbacks = new Set<() => void>();
  private loops: Promise<void>[] = [];
  private running = false;
  private wakeUpRequested = false;
  private readonly metrics = {
    activeJobs: 0,
    jobsCompleted: 0,
    jobsRetried: 0,
    jobsFailed: 0,
    rowsProcessed: 0,
  };

  constructor(
    private readonly jobsService: JobsService,
    private readonly ingestionService: IngestionService,
    @Inject(APP_CONFIG) config: AppConfig,
    @InjectPinoLogger(WorkerService.name) private readonly logger: PinoLogger,
  ) {
    this.settings = config.worker;
  }

  // Start the worker (it can work on several jobs at once, set by WORKER_CONCURRENCY)
  start(): void {
    if (this.running) return;
    this.running = true;

    this.loops = Array.from({ length: this.settings.concurrency }, (_, slot) =>
      this.runLoop(`${hostname()}:${process.pid}:${slot}`),
    );
    this.logger.info({ concurrency: this.settings.concurrency }, 'Job worker started');
  }

  // Stop the worker and wait for running jobs to finish
  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.notify();
    await Promise.all(this.loops);
    this.logger.info('Job worker stopped');
  }

  // Stop the worker when the app shuts down
  async onModuleDestroy(): Promise<void> {
    await this.stop();
  }

  // Wake up the worker right away (called after a new upload)
  notify(): void {
    this.wakeUpRequested = true;
    for (const wakeUp of [...this.wakeUpCallbacks]) wakeUp();
  }

  // Get worker counters for /metrics
  getMetrics(): WorkerMetrics {
    return { running: this.running, ...this.metrics };
  }

  // Keep taking jobs and processing them; wait when there is nothing to do
  private async runLoop(workerId: string): Promise<void> {
    while (this.running) {
      this.wakeUpRequested = false;
      const job = await this.claimNextJob(workerId);
      if (job) {
        await this.execute(job, workerId);
      } else {
        await this.waitForWork();
      }
    }
  }

  // Try to take the next job from the queue (returns null on error)
  private async claimNextJob(workerId: string): Promise<UploadJob | null> {
    try {
      return await this.jobsService.claimNext(workerId, this.settings.lockTimeoutMs);
    } catch (error) {
      this.logger.error({ err: error, workerId }, 'Failed to poll for queued jobs');
      return null;
    }
  }

  // Process one job and mark it completed, or record the failure
  private async execute(job: UploadJob, workerId: string): Promise<void> {
    const context = {
      jobId: job.id,
      attempt: job.attempts,
      maxAttempts: job.maxAttempts,
      workerId,
    };

    if (job.attempts > job.maxAttempts) {
      await this.recordFailure(
        job,
        workerId,
        new PermanentJobError('Exceeded maximum attempts'),
        context,
      );
      return;
    }

    this.metrics.activeJobs += 1;
    const startedAt = performance.now();
    this.logger.info({ ...context, file: job.originalFilename }, 'Job processing started');

    try {
      const stats = await this.ingestionService.processJob(job, {
        onProgress: (progress) => this.reportProgress(job, workerId, progress),
      });

      const stillOwned = await this.jobsService.markCompleted(job.id, workerId, stats);
      if (!stillOwned) throw new JobLockLostError(job.id);

      const durationMs = Math.round(performance.now() - startedAt);
      this.metrics.jobsCompleted += 1;
      this.metrics.rowsProcessed += stats.totalRows;
      this.logger.info(
        {
          ...context,
          stats,
          durationMs,
          rowsPerSecond: Math.round((stats.totalRows / Math.max(durationMs, 1)) * 1000),
        },
        'Job processing completed',
      );
    } catch (error) {
      await this.recordFailure(job, workerId, error, context);
    } finally {
      this.metrics.activeJobs -= 1;
    }
  }

  // Save progress after each batch; stop if another worker took the job
  private async reportProgress(job: UploadJob, workerId: string, stats: JobStats): Promise<void> {
    const stillOwned = await this.jobsService.updateProgress(job.id, workerId, stats);
    if (!stillOwned) throw new JobLockLostError(job.id);
    this.logger.info({ jobId: job.id, ...stats }, 'Job progress');
  }

  // On error: schedule a retry, or mark the job failed if no attempts are left
  private async recordFailure(
    job: UploadJob,
    workerId: string,
    error: unknown,
    context: Record<string, unknown>,
  ): Promise<void> {
    if (error instanceof JobLockLostError) {
      this.logger.warn({ ...context }, 'Job lock lost; another worker now owns this job');
      return;
    }

    const message = errorMessage(error);
    const canRetry = !(error instanceof PermanentJobError) && job.attempts < job.maxAttempts;

    try {
      if (canRetry) {
        const delayMs = exponentialBackoff(job.attempts, this.settings.retryBaseDelayMs);
        await this.jobsService.markForRetry(job.id, workerId, message, delayMs);
        this.metrics.jobsRetried += 1;
        this.logger.warn(
          { ...context, err: error, retryInMs: delayMs },
          'Job failed; retry scheduled',
        );
      } else {
        await this.jobsService.markFailed(job.id, workerId, message);
        this.metrics.jobsFailed += 1;
        this.logger.error({ ...context, err: error }, 'Job failed permanently');
      }
    } catch (stateError) {
      this.logger.error(
        { ...context, err: stateError },
        'Could not record job failure; the lock timeout will release the job',
      );
    }
  }

  // Wait until a new upload wakes us up, or check again after a few seconds
  private waitForWork(): Promise<void> {
    if (this.wakeUpRequested || !this.running) {
      return Promise.resolve();
    }

    return new Promise((resolve) => {
      const wakeUp = () => {
        clearTimeout(timer);
        this.wakeUpCallbacks.delete(wakeUp);
        resolve();
      };
      const timer = setTimeout(wakeUp, this.settings.pollIntervalMs);
      this.wakeUpCallbacks.add(wakeUp);
    });
  }
}
