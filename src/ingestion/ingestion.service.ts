import { pipeline } from 'node:stream/promises';
import { Inject, Injectable } from '@nestjs/common';
import { parse, type CsvError, type Info, type Parser } from 'csv-parse';
import { InjectPinoLogger, PinoLogger } from 'nestjs-pino';
import { PermanentJobError } from '../common/errors.js';
import { APP_CONFIG, type AppConfig } from '../config/configuration.js';
import {
  emptyJobStats,
  type JobStats,
  type RejectedRowDto,
  type UploadJob,
} from '../jobs/dto/upload-job.dto.js';
import { JobsService } from '../jobs/jobs.service.js';
import type { CreateOrderDto } from '../orders/dto/order.dto.js';
import { OrdersService } from '../orders/orders.service.js';
import { StorageService } from '../storage/storage.service.js';
import { validateOrderRow } from './dto/order-row.dto.js';

export const REQUIRED_COLUMNS = [
  'order_id',
  'customer_id',
  'order_date',
  'order_amount',
  'status',
] as const;

const COLUMN_ALIASES: Record<string, string> = {
  order_amout: 'order_amount',
  amount: 'order_amount',
};

export interface ParsedCsvRecord {
  record: Record<string, string>;
  info: Info;
}

export interface ProcessJobOptions {
  onProgress?: (stats: JobStats) => Promise<void>;
}

// Clean up column names, so "Order ID" or "orderId" both become "order_id"
export function normalizeHeader(header: string): string {
  const snakeCase = header
    .trim()
    .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
    .replace(/[\s-]+/g, '_')
    .toLowerCase();
  return COLUMN_ALIASES[snakeCase] ?? snakeCase;
}

// Create a CSV reader that reads row by row and checks that all required columns are present
export function createOrderCsvParser(): Parser {
  return parse({
    bom: true,
    trim: true,
    skip_empty_lines: true,
    relax_column_count: true,
    skip_records_with_error: true,
    info: true,
    columns: (header: string[]) => {
      const columns = header.map(normalizeHeader);
      const missing = REQUIRED_COLUMNS.filter((column) => !columns.includes(column));
      if (missing.length > 0) {
        throw new PermanentJobError(
          `CSV header is missing required columns: ${missing.join(', ')}`,
        );
      }
      return columns;
    },
  });
}

@Injectable()
export class IngestionService {
  private readonly batchSize: number;

  constructor(
    private readonly storageService: StorageService,
    private readonly ordersService: OrdersService,
    private readonly jobsService: JobsService,
    @Inject(APP_CONFIG) config: AppConfig,
    @InjectPinoLogger(IngestionService.name) private readonly logger: PinoLogger,
  ) {
    this.batchSize = config.ingestion.batchSize;
  }

  // Read the CSV from GCS, validate each row and save orders in batches
  async processJob(job: UploadJob, { onProgress }: ProcessJobOptions = {}): Promise<JobStats> {
    const stats = emptyJobStats();
    let orderBatch: CreateOrderDto[] = [];
    let rejectedBatch: RejectedRowDto[] = [];

    // Save the current batch of valid orders to the shards
    const flushOrders = async () => {
      if (orderBatch.length === 0) return;
      const batch = orderBatch;
      orderBatch = [];

      const result = await this.ordersService.bulkUpsert(batch, job.id);
      stats.insertedRows += result.inserted;
      stats.updatedRows += result.updated;
      await onProgress?.({ ...stats });
    };

    // Save the current batch of invalid rows to the meta DB
    const flushRejected = async () => {
      if (rejectedBatch.length === 0) return;
      const batch = rejectedBatch;
      rejectedBatch = [];
      await this.jobsService.saveRejectedRows(job.id, batch);
    };

    // Count an invalid row and add it to the rejected batch
    const reject = (row: RejectedRowDto) => {
      stats.totalRows += 1;
      stats.rejectedRows += 1;
      rejectedBatch.push(row);
      this.logger.warn(
        { jobId: job.id, line: row.lineNumber, errors: row.errors },
        'Rejected order row',
      );
    };

    let lastSkippedLine = -1;
    const parser = createOrderCsvParser();
    // Record rows the CSV parser could not read (e.g. broken quotes)
    parser.on('skip', (error: CsvError & { lines?: number }) => {
      const lineNumber = error.lines ?? 0;
      if (lineNumber === lastSkippedLine) return;
      lastSkippedLine = lineNumber;
      reject({ lineNumber, rawData: null, errors: [{ field: 'row', message: error.message }] });
    });

    await pipeline(
      this.storageService.createReadStream(job.gcsObject),
      parser,
      async (records: AsyncIterable<ParsedCsvRecord>) => {
        for await (const { record, info } of records) {
          const result = validateOrderRow(record);

          if (result.valid) {
            stats.totalRows += 1;
            stats.validRows += 1;
            orderBatch.push(result.order);
            if (orderBatch.length >= this.batchSize) await flushOrders();
          } else {
            reject({ lineNumber: info.lines, rawData: record, errors: result.errors });
            if (rejectedBatch.length >= this.batchSize) await flushRejected();
          }
        }
      },
    );

    await flushOrders();
    await flushRejected();
    return stats;
  }
}
