// Error that should NOT be retried (e.g. CSV is missing columns)
export class PermanentJobError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'PermanentJobError';
  }
}

// Error thrown when another worker has taken over this job
export class JobLockLostError extends Error {
  constructor(jobId: string) {
    super(`Lock on job ${jobId} was lost to another worker`);
    this.name = 'JobLockLostError';
  }
}

// Get a readable message from any error value
export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
