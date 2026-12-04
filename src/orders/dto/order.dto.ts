export const ORDER_STATUSES = [
  'pending',
  'processing',
  'shipped',
  'delivered',
  'cancelled',
  'refunded',
] as const;

export type OrderStatus = (typeof ORDER_STATUSES)[number];

export interface CreateOrderDto {
  orderId: string;
  customerId: string;
  orderDate: string;
  orderAmount: string;
  status: OrderStatus;
}

export interface OrderDto {
  orderId: string;
  customerId: string;
  orderDate: Date;
  orderAmount: string;
  status: OrderStatus;
  uploadJobId: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface UpsertResult {
  inserted: number;
  updated: number;
}
