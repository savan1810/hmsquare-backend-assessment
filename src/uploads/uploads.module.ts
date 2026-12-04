import { Module } from '@nestjs/common';
import { JobsModule } from '../jobs/jobs.module.js';
import { StorageModule } from '../storage/storage.module.js';
import { WorkerModule } from '../worker/worker.module.js';
import { UploadsController } from './uploads.controller.js';
import { UploadsService } from './uploads.service.js';

@Module({
  imports: [StorageModule, JobsModule, WorkerModule],
  controllers: [UploadsController],
  providers: [UploadsService],
})
export class UploadsModule {}
