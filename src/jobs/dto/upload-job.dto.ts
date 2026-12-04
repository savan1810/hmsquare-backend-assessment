export type JobStatus = 'queued' | 'processing' | 'completed' | 'failed';

export interface JobStats {
  totalRows: number;
  validRows: number;
  rejectedRows: number;
  insertedRows: number;
  updatedRows: number;
}

export interface UploadJob {
  id: string;
  status: JobStatus;
  originalFilename: string;
  gcsBucket: string;
  gcsObject: string;
  gcsUri: string;
  fileSizeBytes: number;
  checksumSha256: string;
  attempts: number;
  maxAttempts: number;
  stats: JobStats;
  lastError: string | null;
  createdAt: Date;
  startedAt: Date | null;
  completedAt: Date | null;
}

export interface CreateUploadJobDto {
  id: string;
  originalFilename: string;
  gcsBucket: string;
  gcsObject: string;
  fileSizeBytes: number;
  checksumSha256: string;
  maxAttempts: number;
}

export interface RowError {
  field: string;
  message: string;
}

export interface RejectedRowDto {
  lineNumber: number;
  rawData: Record<string, unknown> | null;
  errors: RowError[];
  createdAt?: Date;
}

// Starting counters for a job (all zero)
export function emptyJobStats(): JobStats {
  return { totalRows: 0, validRows: 0, rejectedRows: 0, insertedRows: 0, updatedRows: 0 };
}
