import { Controller, Get, HttpStatus, Res } from '@nestjs/common';
import type { Response } from 'express';
import { HealthService } from './health.service.js';

@Controller()
export class HealthController {
  constructor(private readonly healthService: HealthService) {}

  // GET /health - 200 if everything is up, 503 if something is down
  @Get('health')
  async health(@Res({ passthrough: true }) res: Response) {
    const result = await this.healthService.check();
    res.status(result.status === 'ok' ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE);
    return result;
  }

  // GET /metrics - app and data statistics
  @Get('metrics')
  metrics() {
    return this.healthService.metrics();
  }
}
