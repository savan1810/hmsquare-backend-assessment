import { createHash } from 'node:crypto';

const MAX_BUCKETS = 32_768;

export interface ShardLocation {
  bucket: number;
  shardIndex: number;
}

export class ShardRouter {
  readonly shardCount: number;
  readonly bucketCount: number;

  // Check and save the number of shards and buckets
  constructor(shardCount: number, bucketCount = 1024) {
    if (!Number.isInteger(shardCount) || shardCount < 1) {
      throw new Error('shardCount must be a positive integer');
    }
    if (!Number.isInteger(bucketCount) || bucketCount < shardCount || bucketCount > MAX_BUCKETS) {
      throw new Error(`bucketCount must be an integer between shardCount and ${MAX_BUCKETS}`);
    }

    this.shardCount = shardCount;
    this.bucketCount = bucketCount;
  }

  // Turn the customer id into a fixed number between 0 and 1023 (same id always gives the same number)
  bucketFor(shardKey: string): number {
    if (!shardKey) {
      throw new Error('Shard key is required');
    }
    const digest = createHash('md5').update(shardKey).digest();
    return digest.readUInt32BE(0) % this.bucketCount;
  }

  // Find the shard for a bucket (with 3 shards: 0-341 -> shard 0, 342-682 -> shard 1, 683-1023 -> shard 2)
  shardForBucket(bucket: number): number {
    return Math.floor((bucket * this.shardCount) / this.bucketCount);
  }

  // Get both the bucket and the shard for a customer id
  locate(shardKey: string): ShardLocation {
    const bucket = this.bucketFor(shardKey);
    return { bucket, shardIndex: this.shardForBucket(bucket) };
  }
}
