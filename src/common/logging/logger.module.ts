import { randomUUID } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { LoggerModule } from 'nestjs-pino';
import { APP_CONFIG, type AppConfig } from '../../config/configuration.js';

// Give every request a tracking id (reuse the caller's x-request-id if sent) and send it back in the response
function resolveRequestId(req: IncomingMessage, res: ServerResponse): string {
  const incoming = req.headers['x-request-id'];
  const requestId = typeof incoming === 'string' && incoming.length > 0 ? incoming : randomUUID();
  res.setHeader('x-request-id', requestId);
  return requestId;
}

// Set up logging for the whole app (each log line is JSON, so it is easy to search)
export function createLoggerModule() {
  return LoggerModule.forRootAsync({
    inject: [APP_CONFIG],
    useFactory: (config: AppConfig) => ({
      pinoHttp: {
        level: config.log.level,
        base: { service: 'orders-ingestion' },
        genReqId: resolveRequestId,
        autoLogging: { ignore: (req: IncomingMessage) => req.url === '/health' },
        transport: config.log.pretty
          ? {
              target: 'pino-pretty',
              options: {
                colorize: true,
                translateTime: 'SYS:HH:MM:ss',
                ignore: 'pid,hostname,service',
              },
            }
          : undefined,
      },
    }),
  });
}
