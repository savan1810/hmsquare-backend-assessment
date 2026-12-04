import { createHash } from 'node:crypto';
import { Transform, type Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { Inject, Injectable, Logger } from '@nestjs/common';
import { Storage, type Bucket, type StorageOptions } from '@google-cloud/storage';
import { OAuth2Client } from 'google-auth-library';
import { APP_CONFIG, type AppConfig } from '../config/configuration.js';

export interface StoredObject {
  bucket: string;
  objectName: string;
  uri: string;
  sizeBytes: number;
  checksum: string;
}

export interface UploadOptions {
  contentType?: string;
  metadata?: Record<string, string>;
}

// Pass the file through unchanged, while counting its size and creating its fingerprint (checksum)
export function createChecksumMeter() {
  const hash = createHash('sha256');
  let sizeBytes = 0;

  const stream = new Transform({
    transform(chunk: Buffer, _encoding, callback) {
      hash.update(chunk);
      sizeBytes += chunk.length;
      callback(null, chunk);
    },
  });

  return {
    stream,
    result: () => ({ sizeBytes, checksum: hash.digest('hex') }),
  };
}

// Dummy login, only used with the local GCS emulator (a fake GCS on your computer)
function createEmulatorAuthClient(): OAuth2Client {
  const client = new OAuth2Client();
  client.setCredentials({ access_token: 'local-emulator' });
  return client;
}

// Decide where to connect: the local emulator for development, or real Google Cloud using your gcloud login
export function buildStorageOptions({ projectId, emulatorHost }: AppConfig['gcs']): StorageOptions {
  if (emulatorHost) {
    return {
      apiEndpoint: emulatorHost,
      projectId: projectId ?? 'local-emulator',
      authClient: createEmulatorAuthClient(),
    };
  }
  return projectId ? { projectId } : {};
}

@Injectable()
export class StorageService {
  private readonly logger = new Logger(StorageService.name);
  private readonly bucket: Bucket;
  private readonly bucketName: string;

  // Connect to the GCS bucket when the app starts
  constructor(@Inject(APP_CONFIG) config: AppConfig) {
    const client = new Storage(buildStorageOptions(config.gcs));
    this.bucketName = config.gcs.bucketName;
    this.bucket = client.bucket(this.bucketName);

    if (config.gcs.emulatorHost) {
      this.logger.warn(
        `Using local GCS emulator at ${config.gcs.emulatorHost} instead of Google Cloud Storage`,
      );
    }
  }

  // Upload a file to the bucket piece by piece and return its details (path, size, checksum)
  async uploadStream(
    source: Readable,
    objectName: string,
    { contentType = 'text/csv', metadata = {} }: UploadOptions = {},
  ): Promise<StoredObject> {
    const meter = createChecksumMeter();
    const destination = this.bucket.file(objectName).createWriteStream({
      resumable: false,
      contentType,
      metadata: { metadata },
    });

    await pipeline(source, meter.stream, destination);

    return {
      bucket: this.bucketName,
      objectName,
      uri: `gs://${this.bucketName}/${objectName}`,
      ...meter.result(),
    };
  }

  // Read a file back from the bucket piece by piece (used by the worker)
  createReadStream(objectName: string): Readable {
    return this.bucket.file(objectName).createReadStream();
  }

  // Delete a file from the bucket (no error if it is already gone)
  async delete(objectName: string): Promise<void> {
    await this.bucket.file(objectName).delete({ ignoreNotFound: true });
  }

  // Check that the bucket exists and we can reach it (used by /health)
  async healthCheck(): Promise<void> {
    const [exists] = await this.bucket.exists();
    if (!exists) {
      throw new Error(`Bucket ${this.bucketName} does not exist or is not accessible`);
    }
  }
}
