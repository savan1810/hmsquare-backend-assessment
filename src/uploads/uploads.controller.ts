import {
  Controller,
  Get,
  HttpStatus,
  Param,
  ParseUUIDPipe,
  Post,
  Query,
  Req,
  Res,
} from '@nestjs/common';
import type { Request, Response } from 'express';
import { PaginationQueryDto } from '../common/dto/pagination-query.dto.js';
import { UploadsService } from './uploads.service.js';

@Controller('upload-orders')
export class UploadsController {
  constructor(private readonly uploadsService: UploadsService) {}

  // POST /upload-orders - upload a CSV file (202 new job, 200 duplicate)
  @Post()
  async upload(@Req() req: Request, @Res({ passthrough: true }) res: Response) {
    const { job, duplicate } = await this.uploadsService.upload(req);

    const statusUrl = `/upload-orders/${job.id}`;
    res.status(duplicate ? HttpStatus.OK : HttpStatus.ACCEPTED).location(statusUrl);

    return {
      message: duplicate
        ? 'This file was already uploaded; returning the existing job'
        : 'File stored in GCS and queued for processing',
      data: job,
      meta: { duplicate, statusUrl },
    };
  }

  // GET /upload-orders/:jobId - get job status and progress
  @Get(':jobId')
  async getStatus(@Param('jobId', new ParseUUIDPipe()) jobId: string) {
    return { data: await this.uploadsService.getJob(jobId) };
  }

  // GET /upload-orders/:jobId/rejected-rows - list invalid rows of a job
  @Get(':jobId/rejected-rows')
  async getRejectedRows(
    @Param('jobId', new ParseUUIDPipe()) jobId: string,
    @Query() query: PaginationQueryDto,
  ) {
    const { items, total } = await this.uploadsService.getRejectedRows(jobId, query);
    return { data: items, meta: { total, limit: query.limit, offset: query.offset } };
  }
}
