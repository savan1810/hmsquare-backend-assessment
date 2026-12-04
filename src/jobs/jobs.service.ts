import { Injectable } from '@nestjs/common';
import { DatabaseService } from '../database/database.service.js';
import type {
  CreateUploadJobDto,
  JobStats,
  JobStatus,
  RejectedRowDto,
  RowError,
  UploadJob,
} from './dto/upload-job.dto.js';

const JOB_COLUMNS = `
  id, status, original_filename, gcs_bucket, gcs_object, file_size_bytes, checksum_sha256,
  attempts, max_attempts, total_rows, valid_rows, rejected_rows, inserted_rows, updated_rows,
  last_error, created_at, started_at, completed_at`;

interface UploadJobRow {
  id: string;
  status: JobStatus;
  original_filename: string;
  gcs_bucket: string;
  gcs_object: string;
  file_size_bytes: string;
  checksum_sha256: string;
  attempts: number;
  max_attempts: number;
  total_rows: number;
  valid_rows: number;
  rejected_rows: number;
  inserted_rows: number;
  updated_rows: number;
  last_error: string | null;
  created_at: Date;
  started_at: Date | null;
  completed_at: Date | null;
}

interface RejectedRowRecord {
  line_number: number;
  raw_data: Record<string, unknown> | null;
  errors: RowError[];
  created_at: Date;
}

// Convert a job row from the database into the object the API returns
function toUploadJob(row: UploadJobRow): UploadJob {
  return {
    id: row.id,
    status: row.status,
    originalFilename: row.original_filename,
    gcsBucket: row.gcs_bucket,
    gcsObject: row.gcs_object,
    gcsUri: `gs://${row.gcs_bucket}/${row.gcs_object}`,
    fileSizeBytes: Number(row.file_size_bytes),
    checksumSha256: row.checksum_sha256,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    stats: {
      totalRows: row.total_rows,
      validRows: row.valid_rows,
      rejectedRows: row.rejected_rows,
      insertedRows: row.inserted_rows,
      updatedRows: row.updated_rows,
    },
    lastError: row.last_error,
    createdAt: row.created_at,
    startedAt: row.started_at,
    completedAt: row.completed_at,
  };
}

// Put the job counters in the order the SQL query expects
function statsParams(stats: JobStats): number[] {
  return [
    stats.totalRows,
    stats.validRows,
    stats.rejectedRows,
    stats.insertedRows,
    stats.updatedRows,
  ];
}

@Injectable()
export class JobsService {
  constructor(private readonly database: DatabaseService) {}

  // Shortcut to the meta database connections
  private get pool() {
    return this.database.metaPool;
  }

  // Create a new job, or return the existing one if the same file (checksum) was already uploaded
  async createIfNotDuplicate(
    job: CreateUploadJobDto,
  ): Promise<{ job: UploadJob; created: boolean }> {
    const { rows } = await this.pool.query<UploadJobRow>(
      `INSERT INTO upload_jobs
         (id, original_filename, gcs_bucket, gcs_object, file_size_bytes, checksum_sha256, max_attempts)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       ON CONFLICT (checksum_sha256) WHERE status <> 'failed' DO NOTHING
       RETURNING ${JOB_COLUMNS}`,
      [
        job.id,
        job.originalFilename,
        job.gcsBucket,
        job.gcsObject,
        job.fileSizeBytes,
        job.checksumSha256,
        job.maxAttempts,
      ],
    );

    if (rows[0]) {
      return { job: toUploadJob(rows[0]), created: true };
    }

    const existing = await this.findActiveByChecksum(job.checksumSha256);
    if (!existing) {
      throw new Error(`Could not resolve duplicate upload for checksum ${job.checksumSha256}`);
    }
    return { job: existing, created: false };
  }

  // Find a job by its id
  async findById(id: string): Promise<UploadJob | null> {
    const { rows } = await this.pool.query<UploadJobRow>(
      `SELECT ${JOB_COLUMNS} FROM upload_jobs WHERE id = $1`,
      [id],
    );
    return rows[0] ? toUploadJob(rows[0]) : null;
  }

  // Find a job (not failed) with the same file checksum
  async findActiveByChecksum(checksum: string): Promise<UploadJob | null> {
    const { rows } = await this.pool.query<UploadJobRow>(
      `SELECT ${JOB_COLUMNS} FROM upload_jobs WHERE checksum_sha256 = $1 AND status <> 'failed'`,
      [checksum],
    );
    return rows[0] ? toUploadJob(rows[0]) : null;
  }

  // Pick the next job from the queue and reserve it, so no other worker takes it
  async claimNext(workerId: string, lockTimeoutMs: number): Promise<UploadJob | null> {
    const { rows } = await this.pool.query<UploadJobRow>(
      `UPDATE upload_jobs
       SET status = 'processing',
           attempts = attempts + 1,
           locked_by = $1,
           locked_at = now(),
           started_at = now(),
           updated_at = now(),
           total_rows = 0, valid_rows = 0, rejected_rows = 0, inserted_rows = 0, updated_rows = 0
       WHERE id = (
         SELECT id FROM upload_jobs
         WHERE (status = 'queued' AND run_after <= now())
            OR (status = 'processing' AND locked_at < now() - $2::int * interval '1 millisecond')
         ORDER BY created_at
         LIMIT 1
         FOR UPDATE SKIP LOCKED
       )
       RETURNING ${JOB_COLUMNS}`,
      [workerId, lockTimeoutMs],
    );
    return rows[0] ? toUploadJob(rows[0]) : null;
  }

  // Save how many rows are done so far, and show this worker is still working on the job
  async updateProgress(id: string, workerId: string, stats: JobStats): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE upload_jobs
       SET total_rows = $3, valid_rows = $4, rejected_rows = $5, inserted_rows = $6, updated_rows = $7,
           locked_at = now(), updated_at = now()
       WHERE id = $1 AND locked_by = $2 AND status = 'processing'`,
      [id, workerId, ...statsParams(stats)],
    );
    return result.rowCount === 1;
  }

  // Mark the job as completed and save the final counters
  async markCompleted(id: string, workerId: string, stats: JobStats): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE upload_jobs
       SET status = 'completed',
           total_rows = $3, valid_rows = $4, rejected_rows = $5, inserted_rows = $6, updated_rows = $7,
           last_error = NULL, locked_by = NULL, locked_at = NULL,
           completed_at = now(), updated_at = now()
       WHERE id = $1 AND locked_by = $2`,
      [id, workerId, ...statsParams(stats)],
    );
    return result.rowCount === 1;
  }

  // Put the job back in the queue to be retried after a delay
  async markForRetry(
    id: string,
    workerId: string,
    error: string,
    delayMs: number,
  ): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE upload_jobs
       SET status = 'queued',
           run_after = now() + $4::int * interval '1 millisecond',
           last_error = $3, locked_by = NULL, locked_at = NULL, updated_at = now()
       WHERE id = $1 AND locked_by = $2`,
      [id, workerId, error, delayMs],
    );
    return result.rowCount === 1;
  }

  // Mark the job as failed for good and save the error
  async markFailed(id: string, workerId: string, error: string): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE upload_jobs
       SET status = 'failed',
           last_error = $3, locked_by = NULL, locked_at = NULL,
           completed_at = now(), updated_at = now()
       WHERE id = $1 AND locked_by = $2`,
      [id, workerId, error],
    );
    return result.rowCount === 1;
  }

  // Count jobs per status (queued, processing, completed, failed)
  async countByStatus(): Promise<Record<JobStatus, number>> {
    const { rows } = await this.pool.query<{ status: JobStatus; count: number }>(
      'SELECT status, count(*)::int AS count FROM upload_jobs GROUP BY status',
    );
    const counts: Record<JobStatus, number> = { queued: 0, processing: 0, completed: 0, failed: 0 };
    for (const row of rows) counts[row.status] = row.count;
    return counts;
  }

  // Save invalid rows in one query (skips rows already saved)
  async saveRejectedRows(jobId: string, rows: RejectedRowDto[]): Promise<void> {
    if (rows.length === 0) return;

    await this.pool.query(
      `INSERT INTO rejected_rows (job_id, line_number, raw_data, errors)
       SELECT $1, r.line_number, r.raw_data, r.errors
       FROM UNNEST($2::int[], $3::jsonb[], $4::jsonb[]) AS r(line_number, raw_data, errors)
       ON CONFLICT (job_id, line_number) DO NOTHING`,
      [
        jobId,
        rows.map((row) => row.lineNumber),
        rows.map((row) => (row.rawData === null ? null : JSON.stringify(row.rawData))),
        rows.map((row) => JSON.stringify(row.errors)),
      ],
    );
  }

  // Get one page of invalid rows for a job, plus the total count
  async findRejectedRows(
    jobId: string,
    { limit, offset }: { limit: number; offset: number },
  ): Promise<{ items: RejectedRowDto[]; total: number }> {
    const [page, total] = await Promise.all([
      this.pool.query<RejectedRowRecord>(
        `SELECT line_number, raw_data, errors, created_at
         FROM rejected_rows
         WHERE job_id = $1
         ORDER BY line_number
         LIMIT $2 OFFSET $3`,
        [jobId, limit, offset],
      ),
      this.pool.query<{ count: number }>(
        'SELECT count(*)::int AS count FROM rejected_rows WHERE job_id = $1',
        [jobId],
      ),
    ]);

    return {
      items: page.rows.map((row) => ({
        lineNumber: row.line_number,
        rawData: row.raw_data,
        errors: row.errors,
        createdAt: row.created_at,
      })),
      total: total.rows[0].count,
    };
  }
}
