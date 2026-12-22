import { createHmac, timingSafeEqual } from 'node:crypto';
import type { Pool } from 'pg';
import { transaction } from './db.js';
import { ApiError, conflict, invalid } from './http.js';
import { lockOrder } from './orders.js';

const paymentId = /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i;
type Webhook = { id: string; type: 'payment.succeeded'; data: { order_id: string; amount: number } };

export function signWebhook(secret: string, raw: Buffer | string, timestamp = Math.floor(Date.now() / 1000)) {
  const digest = createHmac('sha256',secret).update(String(timestamp)).update('.').update(raw).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

export async function paymentWebhook(db: Pool, secret: string, signature: string | undefined, raw: Buffer) {
  const signed = /^t=(\d{1,12}),v1=([a-f\d]{64})$/i.exec(signature ?? '');
  const now = Math.floor(Date.now() / 1000);
  if (!signed || +signed[1] < now - 300 || +signed[1] > now + 30) {
    throw new ApiError(401, 'INVALID_SIGNATURE', 'Invalid webhook signature');
  }
  const expected = createHmac('sha256',secret).update(signed[1]).update('.').update(raw).digest();
  if (!timingSafeEqual(expected, Buffer.from(signed[2], 'hex'))) {
    throw new ApiError(401, 'INVALID_SIGNATURE', 'Invalid webhook signature');
  }

  let event: Webhook;
  try { event = JSON.parse(raw.toString('utf8')); } catch { throw invalid('Invalid webhook JSON'); }
  if (!event || typeof event.id !== 'string' || !event.id.trim() || event.id.length > 200
      || event.type !== 'payment.succeeded' || typeof event.data?.order_id !== 'string'
      || !paymentId.test(event.data.order_id) || !Number.isInteger(event.data.amount) || event.data.amount <= 0) {
    throw invalid('Invalid payment event');
  }

  return transaction(db, async client => {
    const order = await lockOrder(client,event.data.order_id);
    const duplicate = await client.query('SELECT 1 FROM payment_events WHERE id=$1 OR order_id=$2', [event.id,order.id]);
    if (duplicate.rowCount) throw conflict('PAYMENT_REPLAY', 'Payment event was already processed');
    if (order.status !== 'PLACED') throw conflict('ORDER_NOT_PAYABLE', 'Order is not payable');
    if (order.total !== event.data.amount) throw conflict('PAYMENT_AMOUNT_MISMATCH', 'Payment amount must equal order total');
    const inserted = await client.query(
      'INSERT INTO payment_events(id,order_id,amount) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING',
      [event.id,order.id,event.data.amount]
    );
    if (!inserted.rowCount) throw conflict('PAYMENT_REPLAY', 'Payment event was already processed');
    await client.query("UPDATE orders SET payment_status='PAID',updated_at=clock_timestamp() WHERE id=$1", [order.id]);
    return { received: true };
  });
}
