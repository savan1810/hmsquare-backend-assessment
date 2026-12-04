import { plainToInstance, Transform } from 'class-transformer';
import {
  IsIn,
  IsNotEmpty,
  Matches,
  Validate,
  ValidatorConstraint,
  validateSync,
  type ValidatorConstraintInterface,
} from 'class-validator';
import type { RowError } from '../../jobs/dto/upload-job.dto.js';
import {
  ORDER_STATUSES,
  type CreateOrderDto,
  type OrderStatus,
} from '../../orders/dto/order.dto.js';

const IDENTIFIER_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;
const AMOUNT_PATTERN = /^\d{1,12}(\.\d{1,2})?$/;
const TIMESTAMP_PATTERN =
  /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(\.\d{1,6})?)?)?\s*(Z|[+-]\d{2}:?\d{2})?$/i;

const IDENTIFIER_MESSAGE = 'must be 1-64 characters using letters, digits, "-" or "_"';
const REQUIRED_MESSAGE = 'is required';

// Remove spaces around a text value
const trim = ({ value }: { value: unknown }) => (typeof value === 'string' ? value.trim() : value);
// Remove spaces around a text value and make it lowercase
const trimLowerCase = ({ value }: { value: unknown }) =>
  typeof value === 'string' ? value.trim().toLowerCase() : value;

// Turn a time zone like "+0530" into "+05:30" (no zone means UTC)
function normalizeOffset(zone: string | undefined): string {
  if (!zone || zone.toUpperCase() === 'Z') return 'Z';
  return zone.includes(':') ? zone : `${zone.slice(0, 3)}:${zone.slice(3)}`;
}

// Parse a date string; return null for invalid dates like 2024-02-30
export function parseTimestamp(value: string): Date | null {
  const match = TIMESTAMP_PATTERN.exec(value);
  if (!match) return null;

  const [, year, month, day, hour = '00', minute = '00', second = '00', fraction = '', zone] =
    match;

  const calendarDate = new Date(Date.UTC(Number(year), Number(month) - 1, Number(day)));
  const isRealCalendarDay =
    calendarDate.getUTCFullYear() === Number(year) &&
    calendarDate.getUTCMonth() === Number(month) - 1 &&
    calendarDate.getUTCDate() === Number(day);
  const isRealTime = Number(hour) <= 23 && Number(minute) <= 59 && Number(second) <= 59;

  if (!isRealCalendarDay || !isRealTime || Number(year) < 1970) return null;

  const milliseconds = fraction.slice(0, 4);
  const iso = `${year}-${month}-${day}T${hour}:${minute}:${second}${milliseconds}${normalizeOffset(zone)}`;
  const parsed = new Date(iso);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

@ValidatorConstraint({ name: 'isOrderTimestamp' })
class IsOrderTimestamp implements ValidatorConstraintInterface {
  // Valid if the value is a real date or timestamp
  validate(value: unknown): boolean {
    return typeof value === 'string' && parseTimestamp(value) !== null;
  }

  // Error message shown when the date is invalid
  defaultMessage(): string {
    return 'must be a valid ISO 8601 date or timestamp';
  }
}

export class OrderRowDto {
  @Transform(trim)
  @IsNotEmpty({ message: REQUIRED_MESSAGE })
  @Matches(IDENTIFIER_PATTERN, { message: IDENTIFIER_MESSAGE })
  order_id: string;

  @Transform(trim)
  @IsNotEmpty({ message: REQUIRED_MESSAGE })
  @Matches(IDENTIFIER_PATTERN, { message: IDENTIFIER_MESSAGE })
  customer_id: string;

  @Transform(trim)
  @IsNotEmpty({ message: REQUIRED_MESSAGE })
  @Validate(IsOrderTimestamp)
  order_date: string;

  @Transform(trim)
  @IsNotEmpty({ message: REQUIRED_MESSAGE })
  @Matches(AMOUNT_PATTERN, {
    message: 'must be a non-negative decimal with at most 2 decimal places',
  })
  order_amount: string;

  @Transform(trimLowerCase)
  @IsNotEmpty({ message: REQUIRED_MESSAGE })
  @IsIn(ORDER_STATUSES, { message: `must be one of: ${ORDER_STATUSES.join(', ')}` })
  status: string;
}

export type OrderRowValidationResult =
  { valid: true; order: CreateOrderDto } | { valid: false; errors: RowError[] };

// Validate one CSV row: return the clean order, or the list of field errors
export function validateOrderRow(record: Record<string, unknown>): OrderRowValidationResult {
  const row = plainToInstance(OrderRowDto, record);
  const validationErrors = validateSync(row);

  if (validationErrors.length > 0) {
    return {
      valid: false,
      errors: validationErrors.map((error) => {
        const messages = error.constraints ?? {};
        return {
          field: error.property,
          message: messages.isNotEmpty ?? Object.values(messages)[0],
        };
      }),
    };
  }

  return {
    valid: true,
    order: {
      orderId: row.order_id,
      customerId: row.customer_id,
      orderDate: parseTimestamp(row.order_date)!.toISOString(),
      orderAmount: row.order_amount,
      status: row.status as OrderStatus,
    },
  };
}
