import { randomUUID } from 'node:crypto';
import { signWebhook } from '../src/payments.js';
import type { ActorSeed, Point } from '../src/actors.js';

export type Credentials = { id:string; token:string };
export type Actors = { riders:(Credentials & { capacity:number })[]; restaurants:Credentials[]; customers:Credentials[] };
export type OrderResult = { id:string; status:string; total:number; payment_status:string; rider_id:string | null };
export type Offer = { offer_id:string; order_id:string };
export type Tracking = { status:string; order_id:string; occurred_at?:string; eta_seconds?:number | null;
  assignment?:string; location?:{ lat:number; lng:number; received_at:string } | null; stale?:boolean; rider_id?:string | null };
export class HttpFailure extends Error {
  constructor(readonly status:number,readonly data:{ error?:{ code:string } },method:string,path:string) {
    super(`${method} ${path}: ${status} ${JSON.stringify(data)}`);
  }
}

export function client(base:string,secret:string) {
  async function send<T>(method:string,path:string,token?:string,body?:unknown,more:Record<string,string> = {}) {
    const headers:Record<string,string> = { ...more };
    if (token) headers.Authorization = `Bearer ${token}`;
    if (body !== undefined) headers['Content-Type']='application/json';
    const result = await fetch(base+path,{ method,headers,signal:AbortSignal.timeout(12000),
      body:body === undefined ? undefined : typeof body === 'string' ? body : JSON.stringify(body) });
    const data = await result.json();
    if (!result.ok) throw new HttpFailure(result.status,data,method,path);
    return data as T;
  }
  const makeBody = (restaurant:string) => ({
    restaurant_id:restaurant,delivery:{ lat:12.9816,lng:77.6046 },items:[{ sku:'eval-meal',quantity:1 }]
  });
  return {
    send, makeBody,
    actors: (body:ActorSeed) => send<Actors>('POST','/api/eval/actors',undefined,body),
    create: (customer:Credentials,restaurant:Credentials,key = randomUUID() as string) =>
      send<OrderResult>('POST','/api/orders',customer.token,makeBody(restaurant.id),{ 'Idempotency-Key':key }),
    order: (actor:Credentials,id:string) => send<OrderResult>('GET',`/api/orders/${id}`,actor.token),
    status: (actor:Credentials,id:string,status:string) =>
      send<OrderResult>('POST',`/api/orders/${id}/status`,actor.token,{ status }),
    payment: (order:OrderResult,id = randomUUID() as string,amount = order.total) => {
      const raw = JSON.stringify({ id,type:'payment.succeeded',data:{ order_id:order.id,amount } });
      return send('POST','/api/payments/webhook',undefined,raw,{ 'X-Signature':signWebhook(secret,raw) });
    },
    ping: (rider:Credentials,point:Point) => send('POST',`/api/riders/${rider.id}/location`,rider.token,point),
    offers: (rider:Credentials) => send<{ offers:Offer[] }>('GET',`/api/riders/${rider.id}/offers`,rider.token),
    accept: (rider:Credentials,offer:Offer) =>
      send<{ order_id:string;rider_id:string;offer_id:string }>('POST',`/api/riders/${rider.id}/offers/${offer.offer_id}/accept`,rider.token),
    async *track(customer:Credentials,id:string,signal:AbortSignal): AsyncGenerator<Tracking> {
      const response = await fetch(`${base}/api/orders/${id}/track`,{
        headers:{ Authorization:`Bearer ${customer.token}` },signal
      });
      if (!response.ok || !response.body) throw new Error(`Tracking failed with status ${response.status}`);
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = '';
      try {
        for (;;) {
          const { done,value } = await reader.read();
          if (done) return;
          buffer += decoder.decode(value,{ stream:true });
          for (let i = buffer.indexOf('\n\n'); i !== -1; i = buffer.indexOf('\n\n')) {
            const event = buffer.slice(0,i);
            buffer = buffer.slice(i+2);
            const data = event.split('\n').find(line => line.startsWith('data: '));
            if (data) yield JSON.parse(data.slice(6)) as Tracking;
          }
        }
      } finally {
        await reader.cancel().catch(() => undefined);
        reader.releaseLock();
      }
    }
  };
}
