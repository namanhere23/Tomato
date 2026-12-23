import assert from 'node:assert/strict';
import { client } from './client.js';

const base = process.env.TOMATO_BASE_URL?.replace(/\/$/,'');
assert.ok(base,'Set TOMATO_BASE_URL to the isolated evaluation service');
const api = client(base,'unused');
const point = { lat:12.9716,lng:77.5946 };
const { customers:[customer],restaurants:[shop] } = await api.actors({
  riders:0,restaurants:1,customers:1,near:point,rider_capacity:1
});
const order = await api.create(customer,shop);
try {
  for (const question of ['Where is my order?','Why is it late?']) {
    const reply = await api.send<{ status:string; delay_reason:string; order_id:string;
      support?:{source:string;tool?:string;model?:string} }>(
      'POST','/api/support/ask',customer.token,{ order_id:order.id,question });
    assert.equal(reply.order_id,order.id);
    assert.equal(reply.status,'PLACED');
    assert.equal(reply.delay_reason,'PAYMENT_PENDING');
    assert.equal(reply.support?.source,'muse','No completed Muse tool round trip. Check the model, key and provider.');
    assert.equal(reply.support?.tool,'get_order_facts');
    assert.match(reply.support?.model ?? '',/^muse-spark-/);
    console.log({question,status:reply.status,reason:reply.delay_reason,...reply.support});
  }
} finally {
  await api.status(customer,order.id,'CANCELLED');
}
