import { Injectable, NotFoundException } from '@nestjs/common';
import { InjectPinoLogger, PinoLogger } from 'nestjs-pino';
import { withRetry } from '../common/retry.js';
import { DatabaseService, withTransaction } from '../database/database.service.js';
import type { ListOrdersQueryDto } from './dto/list-orders-query.dto.js';
import type { CreateOrderDto, OrderDto, OrderStatus, UpsertResult } from './dto/order.dto.js';

const UPSERT_ORDERS_SQL = `
  INSERT INTO orders (order_id, customer_id, order_date, order_amount, status, bucket, upload_job_id)
  SELECT o.order_id, o.customer_id, o.order_date, o.order_amount, o.status, o.bucket, $7::uuid
  FROM UNNEST($1::varchar[], $2::varchar[], $3::timestamptz[], $4::numeric[], $5::varchar[], $6::smallint[])
    AS o(order_id, customer_id, order_date, order_amount, status, bucket)
  ON CONFLICT (order_id) DO UPDATE SET
    customer_id   = EXCLUDED.customer_id,
    order_date    = EXCLUDED.order_date,
    order_amount  = EXCLUDED.order_amount,
    status        = EXCLUDED.status,
    bucket        = EXCLUDED.bucket,
    upload_job_id = EXCLUDED.upload_job_id,
    updated_at    = now()
  WHERE (orders.customer_id, orders.order_date, orders.order_amount, orders.status)
        IS DISTINCT FROM
        (EXCLUDED.customer_id, EXCLUDED.order_date, EXCLUDED.order_amount, EXCLUDED.status)
  RETURNING (xmax = 0) AS inserted`;

const ORDER_COLUMNS =
  'order_id, customer_id, order_date, order_amount, status, upload_job_id, created_at, updated_at';

interface OrderRow {
  order_id: string;
  customer_id: string;
  order_date: Date;
  order_amount: string;
  status: OrderStatus;
  upload_job_id: string | null;
  created_at: Date;
  updated_at: Date;
}

interface RoutedOrder extends CreateOrderDto {
  bucket: number;
}

// Convert an order row from the database into the object the API returns
function toOrderDto(row: OrderRow): OrderDto {
  return {
    orderId: row.order_id,
    customerId: row.customer_id,
    orderDate: row.order_date,
    orderAmount: row.order_amount,
    status: row.status,
    uploadJobId: row.upload_job_id,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

@Injectable()
export class OrdersService {
  constructor(
    private readonly database: DatabaseService,
    @InjectPinoLogger(OrdersService.name) private readonly logger: PinoLogger,
  ) {}

  // Get one order by id, or 404 if it does not exist
  async getById(orderId: string) {
    const match = await this.findById(orderId);
    if (!match) {
      throw new NotFoundException(`Order ${orderId} not found`);
    }
    return { data: match.order, meta: { shard: match.shardIndex } };
  }

  // List a customer's orders, newest first (only queries that customer's shard)
  async listByCustomer({ customerId, limit, offset }: ListOrdersQueryDto) {
    const { pool, shardIndex } = this.database.route(customerId);
    const { rows } = await pool.query<OrderRow>(
      `SELECT ${ORDER_COLUMNS}
       FROM orders
       WHERE customer_id = $1
       ORDER BY order_date DESC, order_id DESC
       LIMIT $2 OFFSET $3`,
      [customerId, limit, offset],
    );

    return {
      data: rows.map(toOrderDto),
      meta: { customerId, shard: shardIndex, count: rows.length, limit, offset },
    };
  }

  // Search all shards at the same time for an order id
  async findById(orderId: string): Promise<{ order: OrderDto; shardIndex: number } | null> {
    const matches = await Promise.all(
      this.database.shards.map(async (shard) => {
        const { rows } = await shard.pool.query<OrderRow>(
          `SELECT ${ORDER_COLUMNS} FROM orders WHERE order_id = $1`,
          [orderId],
        );
        return rows[0] ? { order: toOrderDto(rows[0]), shardIndex: shard.index } : null;
      }),
    );
    return matches.find((match) => match !== null) ?? null;
  }

  // Save a batch of orders: split them by shard and write to all shards in parallel
  async bulkUpsert(orders: CreateOrderDto[], uploadJobId: string): Promise<UpsertResult> {
    const ordersByShard = this.groupByShard(orders);

    const results = await Promise.all(
      [...ordersByShard].map(([shardIndex, shardOrders]) =>
        this.upsertIntoShard(shardIndex, shardOrders, uploadJobId),
      ),
    );

    return results.reduce(
      (total, result) => ({
        inserted: total.inserted + result.inserted,
        updated: total.updated + result.updated,
      }),
      { inserted: 0, updated: 0 },
    );
  }

  // Count how many orders each shard holds
  async countPerShard(): Promise<Array<{ shard: number; orders: number }>> {
    return Promise.all(
      this.database.shards.map(async (shard) => {
        const { rows } = await shard.pool.query<{ count: number }>(
          'SELECT count(*)::int AS count FROM orders',
        );
        return { shard: shard.index, orders: rows[0].count };
      }),
    );
  }

  // Group orders by their shard and drop duplicate order ids (last one wins)
  private groupByShard(orders: CreateOrderDto[]): Map<number, RoutedOrder[]> {
    const groups = new Map<number, Map<string, RoutedOrder>>();

    for (const order of orders) {
      const { shardIndex, bucket } = this.database.route(order.customerId);
      const group = groups.get(shardIndex) ?? new Map<string, RoutedOrder>();
      group.set(order.orderId, { ...order, bucket });
      groups.set(shardIndex, group);
    }

    return new Map([...groups].map(([shardIndex, group]) => [shardIndex, [...group.values()]]));
  }

  // Save orders into one shard: add new ones, update changed ones, all or nothing, retry on temporary errors
  private upsertIntoShard(
    shardIndex: number,
    orders: RoutedOrder[],
    uploadJobId: string,
  ): Promise<UpsertResult> {
    const pool = this.database.getShardPool(shardIndex);

    return withRetry(
      () =>
        withTransaction(pool, async (client) => {
          const { rows } = await client.query<{ inserted: boolean }>(UPSERT_ORDERS_SQL, [
            orders.map((order) => order.orderId),
            orders.map((order) => order.customerId),
            orders.map((order) => order.orderDate),
            orders.map((order) => order.orderAmount),
            orders.map((order) => order.status),
            orders.map((order) => order.bucket),
            uploadJobId,
          ]);
          const inserted = rows.filter((row) => row.inserted).length;
          return { inserted, updated: rows.length - inserted };
        }),
      {
        onRetry: (error, attempt, delayMs) =>
          this.logger.warn(
            { shardIndex, attempt, delayMs, err: error },
            'Transient error writing batch to shard, retrying',
          ),
      },
    );
  }
}
