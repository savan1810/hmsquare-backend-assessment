import { Inject, Injectable, Logger, type OnApplicationShutdown } from '@nestjs/common';
import pg from 'pg';
import { APP_CONFIG, type AppConfig } from '../config/configuration.js';
import { ShardRouter, type ShardLocation } from './shard-router.js';

export interface Shard {
  index: number;
  pool: pg.Pool;
}

export interface ShardRoute extends ShardLocation {
  pool: pg.Pool;
}

export interface PoolOptions {
  connectionString: string;
  name: string;
  max?: number;
  onError?: (error: Error) => void;
}

// Open a set of reusable connections to one database, instead of connecting every time
export function createPool({ connectionString, name, max = 10, onError }: PoolOptions): pg.Pool {
  const pool = new pg.Pool({
    connectionString,
    max,
    application_name: name,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });

  pool.on('error', (error) => onError?.(error));
  return pool;
}

// Run the work fully or not at all: save everything if it works, undo everything if it fails
export async function withTransaction<T>(
  pool: pg.Pool,
  work: (client: pg.PoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  let brokenConnection: Error | undefined;

  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackError) {
      brokenConnection = rollbackError as Error;
    }
    throw error;
  } finally {
    client.release(brokenConnection);
  }
}

@Injectable()
export class DatabaseService implements OnApplicationShutdown {
  private readonly logger = new Logger(DatabaseService.name);
  readonly metaPool: pg.Pool;
  readonly shards: readonly Shard[];
  readonly router: ShardRouter;

  // Connect to the meta database and to every shard database when the app starts
  constructor(@Inject(APP_CONFIG) config: AppConfig) {
    const { metaUrl, shardUrls, poolSize } = config.database;
    if (shardUrls.length === 0) {
      throw new Error('At least one shard connection string is required');
    }

    this.metaPool = createPool({
      connectionString: metaUrl,
      name: 'orders-meta',
      max: poolSize,
      onError: (error) => this.logger.error(`Idle client error on meta database: ${error.message}`),
    });

    this.shards = shardUrls.map((connectionString, index) => ({
      index,
      pool: createPool({
        connectionString,
        name: `orders-shard-${index}`,
        max: poolSize,
        onError: (error) =>
          this.logger.error(`Idle client error on shard ${index}: ${error.message}`),
      }),
    }));

    this.router = new ShardRouter(shardUrls.length, config.sharding.bucketCount);
  }

  // Number of shards
  get shardCount(): number {
    return this.shards.length;
  }

  // Find which shard a customer belongs to and return its connection pool
  route(customerId: string): ShardRoute {
    const location = this.router.locate(customerId);
    return { ...location, pool: this.shards[location.shardIndex].pool };
  }

  // Get the connection pool of a shard by its number
  getShardPool(shardIndex: number): pg.Pool {
    const shard = this.shards[shardIndex];
    if (!shard) {
      throw new Error(`Unknown shard index ${shardIndex}`);
    }
    return shard.pool;
  }

  // Close all database connections when the app stops
  async onApplicationShutdown(): Promise<void> {
    await Promise.all([this.metaPool.end(), ...this.shards.map((shard) => shard.pool.end())]);
    this.logger.log('Database pools closed');
  }
}
