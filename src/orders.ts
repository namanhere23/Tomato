import { createHash, randomUUID } from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import type { Point } from './actors.js';
import { transaction } from './db.js';
import { conflict, forbidden, invalid, missing, type Actor } from './http.js';
import { lockRiderRoute, withdrawPendingOffers } from './routing.js';

export type Status = 'PLACED' | 'ACCEPTED' | 'READY' | 'PICKED_UP' | 'DELIVERED' | 'CANCELLED';
export const statuses: Status[] = ['PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED'];
export type Order = {
  id: string; customer_id: string; restaurant_id: string; status: Status; total: number;
  payment_status: 'PENDING' | 'PAID' | 'REFUNDED'; rider_id: string | null; updated_at: Date;
};
export type CreateOrder = {
  restaurant_id: string; delivery: Point; items: { sku: string; quantity: number }[];
};

export function orderJson(order: Order) {
  const { id, status, total, payment_status, restaurant_id, rider_id, updated_at } = order;
  // Keep the internal assignment for history and authorized delivery retries.
  const active = status === 'READY' || status === 'PICKED_UP';
  return { id, status, total, payment_status, restaurant_id, rider_id: active ? rider_id ?? null : null, updated_at };
}
export function canSeeOrder(order: Order, actor: Actor) {
  return actor.role === 'admin' || (actor.role === 'customer' && actor.sub === order.customer_id)
    || (actor.role === 'restaurant' && actor.sub === order.restaurant_id)
    || (actor.role === 'rider' && actor.sub === order.rider_id);
}
export async function readOrder(db: Pool, id: string, actor: Actor) {
  const { rows: [order] } = await db.query<Order>(
    `SELECT o.*,a.rider_id FROM orders o LEFT JOIN assignments a ON a.order_id=o.id WHERE o.id=$1`, [id]
  );
  if (!order || !canSeeOrder(order, actor)) throw missing();
  return order;
}

export async function createOrder(db: Pool, customer: string, key: string, body: CreateOrder) {
  const restaurant = body.restaurant_id.toLowerCase();
  const items = body.items.map(({ sku, quantity }) => ({ sku, quantity })).sort((a,b) => a.sku.localeCompare(b.sku, 'en'));
  if (new Set(items.map(item => item.sku)).size !== items.length) throw invalid('Order items must have distinct SKUs');
  const { lat, lng } = body.delivery;
  const canonical = { restaurant_id: restaurant, delivery: { lat, lng }, items };
  const fingerprint = createHash('sha256').update(JSON.stringify(canonical)).digest('hex');

  return transaction(db, async client => {
    const claimed = await client.query(
      'INSERT INTO order_requests (customer_id,key,fingerprint) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING',
      [customer,key,fingerprint]
    );
    if (!claimed.rowCount) {
      const { rows: [record] } = await client.query(
        'SELECT fingerprint,response FROM order_requests WHERE customer_id=$1 AND key=$2', [customer,key]
      );
      if (record.fingerprint !== fingerprint) throw conflict('IDEMPOTENCY_CONFLICT', 'Key was used for another order');
      return record.response as ReturnType<typeof orderJson>;
    }

    const prices = await client.query<{ sku: string; price: number }>(
      'SELECT sku,price FROM menu_items WHERE restaurant_id=$1 AND sku=ANY($2::text[])',
      [restaurant,items.map(item => item.sku)]
    );
    if (prices.rowCount !== items.length) throw invalid('Restaurant or menu item is unavailable');
    const bySku = new Map(prices.rows.map(({ sku, price }) => [sku,price]));
    const total = items.reduce((sum,item) => sum + bySku.get(item.sku)! * item.quantity, 0);
    if (total > 2147483647) throw invalid('Order total is too large');

    const { rows: [order] } = await client.query<Order>(
      `INSERT INTO orders (id,customer_id,restaurant_id,delivery,items,total)
       VALUES ($1,$2,$3,ST_SetSRID(ST_MakePoint($4,$5),4326)::geography,$6,$7) RETURNING *`,
      [randomUUID(),customer,restaurant,lng,lat,JSON.stringify(items),total]
    );
    await client.query("INSERT INTO order_events (order_id,status) VALUES ($1,'PLACED')", [order.id]);
    const response = orderJson(order);
    await client.query('UPDATE order_requests SET response=$3 WHERE customer_id=$1 AND key=$2',
      [customer,key,JSON.stringify(response)]);
    return response;
  });
}

export async function lockOrder(client: PoolClient, id: string) {
  const { rows: [order] } = await client.query<Order>('SELECT * FROM orders WHERE id=$1 FOR UPDATE', [id]);
  if (!order) throw missing();
  return order;
}

export async function changeStatus(db: Pool, id: string, actor: Actor, target: Status) {
  return transaction(db, client => changeStatusInTransaction(client,id,actor,target));
}

export async function changeStatusInTransaction(client:PoolClient, id:string, actor:Actor, target:Status) {
  const order = await lockOrder(client,id);
  const { rows: [assignment] } = await client.query<{ rider_id: string }>(
    'SELECT rider_id FROM assignments WHERE order_id=$1', [id]
  );
  order.rider_id = assignment?.rider_id ?? null;
  if (!canSeeOrder(order, actor)) throw missing();
  const allowedRoles: Record<Status, string[]> = {
    PLACED: [], ACCEPTED: ['restaurant'], READY: ['restaurant'], PICKED_UP: ['rider'],
    DELIVERED: ['rider'], CANCELLED: ['customer','restaurant','admin']
  };
  if (!allowedRoles[target].includes(actor.role)) throw forbidden();
  if (order.status === target) return orderJson(order);

  const previous: Partial<Record<Status, Status>> = {
    ACCEPTED: 'PLACED', READY: 'ACCEPTED', PICKED_UP: 'READY', DELIVERED: 'PICKED_UP'
  };
  const legal = target === 'CANCELLED'
    ? (actor.role === 'customer' ? order.status === 'PLACED' : ['PLACED','ACCEPTED','READY'].includes(order.status))
    : previous[target] === order.status;
  if (!legal) throw conflict('ILLEGAL_TRANSITION', 'Order cannot transition to this status');
  if (target === 'ACCEPTED' && order.payment_status !== 'PAID') {
    throw conflict('PAYMENT_REQUIRED', 'Payment must succeed before accepting the order');
  }
  if (target === 'READY') await client.query('INSERT INTO dispatch_jobs(order_id) VALUES ($1)', [id]);
  if (target === 'PICKED_UP') {
    await lockRiderRoute(client,actor.sub);
    await withdrawPendingOffers(client,actor.sub);
  }

  if (target === 'CANCELLED' || target === 'DELIVERED') {
    await client.query('DELETE FROM dispatch_jobs WHERE order_id=$1', [id]);
    const state = target === 'CANCELLED' ? 'CANCELLED' : 'COMPLETED';
    await client.query(
      "UPDATE offers SET state=$2,ended_at=clock_timestamp() WHERE order_id=$1 AND state IN ('PENDING','ACCEPTED')", [id,state]
    );
  }

  const refund = target === 'CANCELLED' && order.payment_status === 'PAID';
  if (refund) await client.query('INSERT INTO mock_refunds(order_id) VALUES ($1)', [id]);
  const { rows: [updated] } = await client.query<Order>(
    `UPDATE orders SET status=$2, updated_at=clock_timestamp(),
     ready_at=CASE WHEN $2='READY' THEN clock_timestamp() ELSE ready_at END,
     payment_status=CASE WHEN $3 THEN 'REFUNDED' ELSE payment_status END
     WHERE id=$1 RETURNING *`, [id,target,refund]
  );
  await client.query('INSERT INTO order_events(order_id,status) VALUES ($1,$2)', [id,target]);
  return orderJson({ ...updated, rider_id: order.rider_id });
}
