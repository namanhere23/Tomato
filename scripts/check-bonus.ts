import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { client, HttpFailure } from './client.js';

const base = process.env.TOMATO_BASE_URL?.replace(/\/$/,'');
assert.ok(base,'Set TOMATO_BASE_URL to the isolated evaluation API');
const api = client(base,process.env.PAYMENT_WEBHOOK_SECRET ?? 'whsec_aiopen_r2_test');
// Use an isolated location so unrelated orders cannot take this rider's slots.
const near = { lat:10+Math.random()*10,lng:72+Math.random()*8 };
const { customers:[customer],restaurants:[restaurant],riders:[rider] } =
  await api.actors({ customers:1,restaurants:1,riders:1,rider_capacity:2,near });
const pressure = () => api.send<{ surge:boolean; waiting_orders:number; idle_riders:number }>(
  'GET',`/api/restaurants/${restaurant.id}/dispatch`,restaurant.token
);
const route = () => api.send<{ batched:boolean; stops:{ type:string;order_id?:string }[] }>(
  'GET',`/api/riders/${rider.id}/route`,rider.token
);
const ids:string[] = [];
async function ready(lat:number,lng=0) {
  const order = await api.create(customer,restaurant,undefined,{ lat:near.lat+lat,lng:near.lng+lng });
  ids.push(order.id);
  await api.payment(order);
  await api.status(restaurant,order.id,'ACCEPTED');
  await api.status(restaurant,order.id,'READY');
  return order.id;
}
async function accept(id:string) {
  const deadline = Date.now()+15000;
  while (Date.now()<deadline) {
    const { offers } = await api.offers(rider);
    const offer = offers.find(o=>o.order_id===id);
    if (offer) return api.accept(rider,offer);
    await wait(300);
  }
  throw new Error('No matching offer within 15 seconds. Check the worker and dispatch radius.');
}

try {
  assert.equal((await pressure()).idle_riders,1,'Run in an area with no other riders');
  const first = await ready(0.009);
  await accept(first);
  // Two opposite-direction orders must wait. The third candidate adds about 14% to the direct trip.
  await ready(-0.01);
  await ready(-0.02);
  assert.equal((await pressure()).surge,true);
  await api.ping(rider,near);
  const second = await ready(0.009,0.0015);
  await accept(second);
  const plan = await route();
  assert.equal(plan.batched,true);
  assert.deepEqual(plan.stops.map(s=>s.type),['pickup','dropoff','dropoff']);
  assert.deepEqual(plan.stops.slice(1).map(s=>s.order_id),[first,second]);
  console.log('PASS: surge admitted a compatible pair with one pickup and two ordered drops.');

  // A nonexistent order exercises customer limits before any paid model call.
  const body = { order_id:randomUUID(),question:'Where is my order?' };
  const burst = await Promise.allSettled(Array.from({ length:11 },()=>
    api.send('POST','/api/support/ask',customer.token,body)));
  const errors = burst.map(r=>r.status==='rejected' && r.reason instanceof HttpFailure ? r.reason.data.error?.code : null);
  assert.equal(errors.filter(e=>e==='NOT_FOUND').length,10);
  assert.equal(errors.filter(e=>e==='RATE_LIMITED').length,1);
  console.log('PASS: the eleventh support request was rate limited.');
} finally {
  const cleanup = await Promise.allSettled(ids.map(id=>api.status(restaurant,id,'CANCELLED')));
  if (cleanup.some(r=>r.status==='rejected')) {
    console.error('Some synthetic orders could not be cancelled.');
    process.exitCode = 1;
  }
}
assert.equal((await pressure()).surge,false);
assert.deepEqual((await route()).stops,[]);
console.log('PASS: cancellations cleared the route and surge ended.');
