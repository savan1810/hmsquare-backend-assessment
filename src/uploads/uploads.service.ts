import { randomUUID } from 'node:crypto';
import path from 'node:path';
import type { Readable } from 'node:stream';
import {
  BadGatewayException,
  BadRequestException,
  HttpException,
  Inject,
  Injectable,
  NotFoundException,
  PayloadTooLargeException,
  UnsupportedMediaTypeException,
} from '@nestjs/common';
import busboy from 'busboy';
import type { Request } from 'express';
import { InjectPinoLogger, PinoLogger } from 'nestjs-pino';
import { errorMessage } from '../common/errors.js';
import { APP_CONFIG, type AppConfig } from '../config/configuration.js';
import type { UploadJob } from '../jobs/dto/upload-job.dto.js';
import { JobsService } from '../jobs/jobs.service.js';
import { StorageService, type StoredObject } from '../storage/storage.service.js';
import { WorkerService } from '../worker/worker.service.js';

const FILE_FIELD_NAME = 'file';
const CSV_FILE_PATTERN = /\.csv$/i;

export interface IncomingFile {
  stream: Readable;
  filename: string;
}

export interface UploadResult {
  job: UploadJob;
  duplicate: boolean;
}

@Injectable()
export class UploadsService {
  constructor(
    private readonly storageService: StorageService,
    private readonly jobsService: JobsService,
    private readonly workerService: WorkerService,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    @InjectPinoLogger(UploadsService.name) private readonly logger: PinoLogger,
  ) {}

  // Read the uploaded file from the request and process it
  upload(req: Request): Promise<UploadResult> {
    return this.receiveFile(req, (file) => this.acceptFile(file));
  }

  // Check the file, store it in GCS, create the job and wake the worker
  async acceptFile(file: IncomingFile): Promise<UploadResult> {
    if (!CSV_FILE_PATTERN.test(file.filename)) {
      file.stream.resume();
      throw new UnsupportedMediaTypeException('Only .csv files are supported');
    }

    const jobId = randomUUID();
    const objectName = this.buildObjectName(jobId, file.filename);
    const stored = await this.uploadToStorage(jobId, objectName, file);

    if (stored.sizeBytes === 0) {
      await this.discardObject(objectName);
      throw new BadRequestException('Uploaded file is empty');
    }

    const { job, created } = await this.jobsService.createIfNotDuplicate({
      id: jobId,
      originalFilename: file.filename,
      gcsBucket: stored.bucket,
      gcsObject: stored.objectName,
      fileSizeBytes: stored.sizeBytes,
      checksumSha256: stored.checksum,
      maxAttempts: this.config.worker.maxAttempts,
    });

    if (!created) {
      this.logger.info(
        { jobId: job.id, checksum: stored.checksum },
        'Duplicate file detected; returning the existing job',
      );
      await this.discardObject(objectName);
      return { job, duplicate: true };
    }

    this.workerService.notify();
    this.logger.info({ jobId }, 'Upload job queued for processing');
    return { job, duplicate: false };
  }

  // Get a job by id, or 404 if it does not exist
  async getJob(jobId: string): Promise<UploadJob> {
    const job = await this.jobsService.findById(jobId);
    if (!job) {
      throw new NotFoundException(`Upload job ${jobId} not found`);
    }
    return job;
  }

  // Get the invalid rows of a job (checks the job exists first)
  async getRejectedRows(jobId: string, page: { limit: number; offset: number }) {
    await this.getJob(jobId);
    return this.jobsService.findRejectedRows(jobId, page);
  }

  // Take the file out of the form-data request and pass it on piece by piece (never loads the whole file into memory)
  private receiveFile<T>(req: Request, handleFile: (file: IncomingFile) => Promise<T>): Promise<T> {
    if (!req.is('multipart/form-data')) {
      return Promise.reject(
        new UnsupportedMediaTypeException('Request must be multipart/form-data'),
      );
    }

    const maxFileSizeBytes = this.config.upload.maxFileSizeBytes;

    return new Promise<T>((resolve, reject) => {
      const parser = busboy({
        headers: req.headers,
        limits: { files: 1, fileSize: maxFileSizeBytes },
      });
      let handling: Promise<T> | undefined;

      // Stop reading the request and return the error
      const abort = (error: unknown) => {
        req.unpipe(parser);
        req.resume();
        reject(error);
      };

      parser.on('file', (fieldName, stream, info) => {
        if (fieldName !== FILE_FIELD_NAME || handling) {
          stream.resume();
          return;
        }

        stream.on('limit', () => {
          const limitMb = Math.round(maxFileSizeBytes / 1024 / 1024);
          stream.destroy(
            new PayloadTooLargeException(`File exceeds the ${limitMb} MB upload limit`),
          );
        });

        handling = handleFile({ stream, filename: info.filename ?? '' });
        handling.catch(abort);
      });

      parser.on('error', (error) =>
        abort(new BadRequestException(`Malformed multipart body: ${errorMessage(error)}`)),
      );

      parser.on('close', () => {
        if (!handling) {
          reject(
            new BadRequestException(
              `A CSV file must be sent in the "${FILE_FIELD_NAME}" form field`,
            ),
          );
          return;
        }
        handling.then(resolve, reject);
      });

      req.pipe(parser);
    });
  }

  // Send the file to GCS piece by piece and log how long it took
  private async uploadToStorage(
    jobId: string,
    objectName: string,
    file: IncomingFile,
  ): Promise<StoredObject> {
    const startedAt = performance.now();
    this.logger.info({ jobId, filename: file.filename, objectName }, 'Upload to GCS started');

    try {
      const stored = await this.storageService.uploadStream(file.stream, objectName, {
        contentType: 'text/csv',
        metadata: { jobId, originalFilename: file.filename },
      });
      this.logger.info(
        {
          jobId,
          uri: stored.uri,
          sizeBytes: stored.sizeBytes,
          durationMs: Math.round(performance.now() - startedAt),
        },
        'Upload to GCS finished',
      );
      return stored;
    } catch (error) {
      if (error instanceof HttpException) throw error;
      this.logger.error({ jobId, err: error }, 'Upload to GCS failed');
      throw new BadGatewayException('Failed to store the file in Google Cloud Storage');
    }
  }

  // Build a safe GCS path: prefix/date/jobId/filename
  private buildObjectName(jobId: string, filename: string): string {
    const datePrefix = new Date().toISOString().slice(0, 10);
    const safeName = path.basename(filename).replace(/[^A-Za-z0-9._-]/g, '_');
    return `${this.config.gcs.uploadPrefix}/${datePrefix}/${jobId}/${safeName}`;
  }

  // Delete an unneeded file from GCS (only logs a warning if it fails)
  private async discardObject(objectName: string): Promise<void> {
    try {
      await this.storageService.delete(objectName);
    } catch (error) {
      this.logger.warn({ objectName, err: error }, 'Could not delete unused GCS object');
    }
  }
}
