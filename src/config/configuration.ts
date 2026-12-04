export const APP_CONFIG = Symbol('APP_CONFIG');

export interface DatabaseConfig {
  metaUrl: string;
  shardUrls: string[];
  poolSize: number;
}

export interface WorkerConfig {
  runInProcess: boolean;
  concurrency: number;
  pollIntervalMs: number;
  lockTimeoutMs: number;
  maxAttempts: number;
  retryBaseDelayMs: number;
}

export interface AppConfig {
  env: string;
  port: number;
  log: { level: string; pretty: boolean };
  database: DatabaseConfig;
  sharding: { bucketCount: number };
  gcs: { bucketName: string; projectId?: string; uploadPrefix: string; emulatorHost?: string };
  upload: { maxFileSizeBytes: number };
  ingestion: { batchSize: number };
  worker: WorkerConfig;
}

type Env = NodeJS.ProcessEnv;

// Read an env variable; return undefined if it is empty
function readOptional(env: Env, name: string): string | undefined {
  const value = env[name]?.trim();
  return value ? value : undefined;
}

// Read an env variable; throw an error if it is missing
function readRequired(env: Env, name: string): string {
  const value = readOptional(env, name);
  if (value === undefined) {
    throw new Error(`Missing required environment variable: ${name}`);
  }
  return value;
}

// Read an env variable as a positive number, or use the default
function readPositiveInt(env: Env, name: string, fallback: number): number {
  const raw = readOptional(env, name);
  if (raw === undefined) return fallback;

  const value = Number(raw);
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`Environment variable ${name} must be a positive integer, received "${raw}"`);
  }
  return value;
}

// Read an env variable as true/false, or use the default
function readBoolean(env: Env, name: string, fallback: boolean): boolean {
  const raw = readOptional(env, name);
  if (raw === undefined) return fallback;
  return ['true', '1', 'yes'].includes(raw.toLowerCase());
}

// Read a comma-separated env variable as a list
function readList(env: Env, name: string): string[] {
  return readRequired(env, name)
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean);
}

// Load database connection settings from env
export function loadDatabaseConfig(env: Env = process.env): DatabaseConfig {
  return {
    metaUrl: readRequired(env, 'META_DATABASE_URL'),
    shardUrls: readList(env, 'SHARD_DATABASE_URLS'),
    poolSize: readPositiveInt(env, 'DB_POOL_SIZE', 10),
  };
}

// Load all app settings from env (with defaults)
export function loadConfig(env: Env = process.env): AppConfig {
  return {
    env: readOptional(env, 'NODE_ENV') ?? 'development',
    port: readPositiveInt(env, 'PORT', 3005),
    log: {
      level: readOptional(env, 'LOG_LEVEL') ?? 'info',
      pretty: readBoolean(env, 'LOG_PRETTY', false),
    },
    database: loadDatabaseConfig(env),
    sharding: {
      bucketCount: readPositiveInt(env, 'SHARD_BUCKET_COUNT', 1024),
    },
    gcs: {
      bucketName: readRequired(env, 'GCS_BUCKET'),
      projectId: readOptional(env, 'GCP_PROJECT_ID'),
      uploadPrefix: readOptional(env, 'GCS_UPLOAD_PREFIX') ?? 'orders/uploads',
      emulatorHost: readOptional(env, 'GCS_EMULATOR_HOST'),
    },
    upload: {
      maxFileSizeBytes: readPositiveInt(env, 'MAX_UPLOAD_SIZE_MB', 50) * 1024 * 1024,
    },
    ingestion: {
      batchSize: readPositiveInt(env, 'INGEST_BATCH_SIZE', 1000),
    },
    worker: {
      runInProcess: readBoolean(env, 'RUN_WORKER_IN_PROCESS', true),
      concurrency: readPositiveInt(env, 'WORKER_CONCURRENCY', 2),
      pollIntervalMs: readPositiveInt(env, 'WORKER_POLL_INTERVAL_MS', 2000),
      lockTimeoutMs: readPositiveInt(env, 'WORKER_LOCK_TIMEOUT_MS', 5 * 60 * 1000),
      maxAttempts: readPositiveInt(env, 'JOB_MAX_ATTEMPTS', 3),
      retryBaseDelayMs: readPositiveInt(env, 'JOB_RETRY_BASE_DELAY_MS', 5000),
    },
  };
}
