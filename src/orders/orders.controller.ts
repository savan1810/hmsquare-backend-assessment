import { Controller, Get, Param, Query } from '@nestjs/common';
import { ListOrdersQueryDto } from './dto/list-orders-query.dto.js';
import { OrdersService } from './orders.service.js';

@Controller('orders')
export class OrdersController {
  constructor(private readonly ordersService: OrdersService) {}

  // GET /orders?customerId= - list a customer's orders
  @Get()
  list(@Query() query: ListOrdersQueryDto) {
    return this.ordersService.listByCustomer(query);
  }

  // GET /orders/:orderId - get one order
  @Get(':orderId')
  getById(@Param('orderId') orderId: string) {
    return this.ordersService.getById(orderId);
  }
}
