import assert from 'node:assert/strict';
import { createHmac,randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { after, before, test } from 'node:test';
import { cleanup,finishPickups } from '../src/simulation-cleanup.js';
import { settleTrips } from '../scripts/settle.js';
import { buildApi } from '../src/api.js';
import { openDb,migrate } from '../src/db.js';
import { claimJobs,processJob,runWorker } from '../src/dispatch.js';
import { signWebhook } from '../src/payments.js';
import { recoverOffline } from '../src/recovery.js';
import { auth } from '../src/http.js';
import { client,HttpFailure,type Credentials,type OrderResult,type Offer } from '../scripts/client.js';
import { workload } from '../scripts/workload.js';

const url = process.env.TEST_DATABASE_URL;
if (!url) throw new Error('Set TEST_DATABASE_URL to a PostgreSQL database with PostGIS available');
const schema = `tomato_test_${randomUUID().replaceAll('-','')}`;
const root = openDb(url);
const db = openDb(url,{ options:`-c search_path=${schema},public`, application_name:schema });
const secret = 'whsec_aiopen_r2_test';
const cfg = {
  jwtSecret:'integration-test-signing-key-32-characters',paymentSecret:secret,evalHooks:true,
  trackingInterval:75,support:{ model:'test-model',speed:7,roadFactor:1.25 }
};
const near = { lat:12.9716,lng:77.5946 };
let app:Awaited<ReturnType<typeof buildApi>>;
let http:ReturnType<typeof client>;
let schemaCreated = false;

before(async () => {
  await root.query(`CREATE SCHEMA ${schema}`);
  schemaCreated = true;
  await migrate(db);
  app = await buildApi(db,cfg);
  const base = await app.listen({ port:0,host:'127.0.0.1' });
  http = client(base,secret);
});
after(async () => {
  await app?.close();
  await db.end();
  try { if (schemaCreated) await root.query(`DROP SCHEMA ${schema} CASCADE`); }
  finally { await root.end(); }
});

const actors = (riders:number,capacity = 1) =>
  http.actors({ riders,restaurants:1,customers:2,near,rider_capacity:capacity });
const rejects = (code:string,status = 409) => (error:unknown) =>
  error instanceof HttpFailure && error.status === status && error.data.error?.code === code;
async function ready(customer:Credentials, restaurant:Credentials, delivery?:typeof near) {
  const order = await http.create(customer,restaurant,undefined,delivery);
  await http.payment(order);
  await http.status(restaurant,order.id,'ACCEPTED');
  await http.status(restaurant,order.id,'READY');
  return order;
}
async function findOffer(rider:Credentials,order:string) {
  for (let i=0;i<80;i++) {
    const { offers } = await http.offers(rider);
    const offer = offers.find(o => o.order_id === order);
    if (offer) return offer;
    await wait(30);
  }
  throw new Error(`No rider offer for ${order}`);
}
async function withWorkers(operation:() => Promise<void>) {
  const stop = new AbortController();
  const runners = [1,2].map(() => runWorker(db,{ radius:5000,signal:stop.signal,interval:30 }));
  try { await operation(); }
  finally { stop.abort(); await Promise.all(runners); }
}

test('exact evaluator fixtures, OpenAPI, and disabled evaluation endpoint',async () => {
  const result = await actors(2,2);
  assert.deepEqual(Object.keys(result).sort(),['customers','restaurants','riders']);
  assert.deepEqual(Object.keys(result.riders[0]).sort(),['capacity','id','token']);
  assert.equal(result.riders[0].capacity,2);
  assert.deepEqual(Object.keys(result.restaurants[0]).sort(),['id','token']);
  assert.deepEqual(Object.keys(result.customers[0]).sort(),['id','token']);
  assert.deepEqual(await http.offers(result.riders[0]),{ offers:[] });
  await assert.rejects(http.offers({ ...result.riders[0],token:result.riders[1].token }),rejects('NOT_FOUND',404));
  const contract = await app.inject('/docs/json');
  assert.equal(contract.statusCode,200);
  const { paths,components } = contract.json();
  const requiredRoutes = {
    '/healthz':['get'],
    '/healthz/worker':['get'],
    '/api/orders':['post'],
    '/api/orders/{id}':['get'],
    '/api/orders/{id}/status':['post'],
    '/api/orders/{id}/track':['get'],
    '/api/riders/{id}/location':['post'],
    '/api/riders/{id}/offers':['get'],
    '/api/riders/{id}/route':['get'],
    '/api/restaurants/{id}/dispatch':['get'],
    '/api/riders/{id}/offers/{offerId}/accept':['post'],
    '/api/payments/webhook':['post'],
    '/api/eval/actors':['post'],
    '/api/support/ask':['post'],
    '/api/orders/{id}/delay':['get'],
    '/api/admin/operations':['get'],
    '/metrics':['get']
  };
  for (const [path,methods] of Object.entries(requiredRoutes)) {
    for (const method of methods) assert.ok(paths[path]?.[method],`OpenAPI is missing ${method.toUpperCase()} ${path}`);
  }
  for (const path of Object.keys(paths)) {
    for (const method of Object.keys(paths[path])) {
      const { responses } = paths[path][method];
      const code = path==='/api/orders' && method==='post' ? 201 : 200;
      const mime = path==='/metrics' ? 'text/plain' : path.endsWith('/track') ? 'text/event-stream' : 'application/json';
      const schema = responses[code]?.content?.[mime]?.schema;
      assert.ok(schema,`No ${code} ${mime} schema for ${method} ${path}`);
      if (mime==='application/json') assert.ok(Object.keys(schema.properties).length);
      else assert.equal(schema.type,'string');
      const envelope = responses.default.content['application/json'].schema.properties.error;
      assert.deepEqual(envelope.required.sort(),['code','message','request_id']);
    }
  }
  assert.equal(components.schemas.TrackingSnapshot.properties.eta_seconds.nullable,true);
  assert.ok(components.schemas.StatusEvent.required.includes('occurred_at'));
  assert.ok(paths['/api/riders/{id}/offers/{offerId}/accept'].post.responses['409']);
  const payment = paths['/api/payments/webhook'].post.requestBody.content['application/json'].schema;
  assert.equal(payment.additionalProperties,false);
  assert.equal(payment.properties.data.additionalProperties,false);
  const sig = paths['/api/payments/webhook'].post.parameters.find((p:{name:string})=>p.name==='x-signature');
  assert.equal(sig.required,true);
  const docs = await app.inject('/docs');
  assert.ok(docs.statusCode >= 200 && docs.statusCode < 400);
  assert.equal((await app.inject('/docs/')).statusCode,200);
  const disabled = await buildApi(db,{ ...cfg,evalHooks:false });
  try {
    assert.equal((await disabled.inject({ method:'POST',url:'/api/eval/actors',payload:{} })).statusCode,404);
  } finally { await disabled.close(); }
  await db.query('DELETE FROM rider_locations WHERE rider_id=ANY($1::uuid[])',[result.riders.map(r => r.id)]);
});

test('webhook authenticates the exact bytes before strict validation and never consumes rejected events',async()=>{
  const { customers:[customer],restaurants:[shop] } = await actors(0);
  const order = await http.create(customer,shop);
  const event = { id:'order-भुगतान-'+randomUUID(),type:'payment.succeeded',data:{ order_id:order.id,amount:order.total } };
  const t = Math.floor(Date.now()/1000);
  const raw = JSON.stringify(event,null,2)+'\n';
  function send(payload:string|Buffer,signed=payload,mime='application/json; charset=utf-8') {
    const mac = createHmac('sha256',secret).update(t+'.').update(signed).digest('hex');
    return app.inject({ method:'POST',url:'/api/payments/webhook',payload,
      headers:{ 'content-type':mime,'x-signature':`t=${t},v1=${mac}` } });
  }
  assert.equal((await send(raw+' ',raw)).statusCode,401);
  await assert.rejects(http.send('POST','/api/payments/webhook',undefined,raw),rejects('INVALID_SIGNATURE',401));
  assert.equal((await send('{',raw)).statusCode,401);
  assert.equal((await send('{')).statusCode,400);
  assert.equal((await send(Buffer.from([0xff]))).statusCode,400);
  assert.equal((await send(raw,raw,'text/plain')).statusCode,415);
  for (const bad of [
    { ...event,metadata:{} },{ ...event,data:{...event.data,extra:true} },
    { ...event,id:'   ' },{ ...event,id:'bad\u0000id' },{ ...event,type:'payment.failed' },
    { ...event,data:{ order_id:order.id } },{ ...event,data:null },
    ...[0,1.5,'1200',2147483648].map(amount=>({ ...event,data:{ ...event.data,amount } }))
  ]) {
    const response = await send(JSON.stringify(bad));
    assert.equal(response.statusCode,400,response.body);
    assert.equal(response.json().error.code,'VALIDATION_ERROR');
    assert.ok(response.json().error.request_id);
  }
  assert.equal((await http.order(customer,order.id)).payment_status,'PENDING');
  assert.equal((await db.query('SELECT 1 FROM payment_events WHERE order_id=$1',[order.id])).rowCount,0);
  assert.deepEqual((await send(raw)).json(),{received:true});
  assert.equal((await send(raw)).json().error.code,'PAYMENT_REPLAY');
  await http.status(customer,order.id,'CANCELLED');
});

test('concurrent idempotency, access checks, strict transitions and signed payment replays',async () => {
  const { customers:[customer,other],restaurants:[restaurant] } = await actors(0);
  const key = randomUUID();
  const copies = await Promise.all(Array.from({ length:12 },() => http.create(customer,restaurant,key)));
  const order = copies[0];
  assert.ok(copies.every(copy => copy.id === order.id && copy.total === order.total && copy.status === 'PLACED'));
  assert.deepEqual(copies[0],copies[1]);
  const different = http.makeBody(restaurant.id);
  different.items[0].quantity++;
  await assert.rejects(http.send('POST','/api/orders',customer.token,different,{ 'Idempotency-Key':key }),rejects('IDEMPOTENCY_CONFLICT'));
  await assert.rejects(http.order(other,order.id),rejects('NOT_FOUND',404));
  await assert.rejects(http.status(restaurant,order.id,'READY'),rejects('ILLEGAL_TRANSITION'));
  await assert.rejects(http.status(restaurant,order.id,'ACCEPTED'),rejects('PAYMENT_REQUIRED'));

  const eventId = randomUUID();
  const raw = JSON.stringify({ id:eventId,type:'payment.succeeded',data:{ order_id:order.id,amount:order.total } });
  await assert.rejects(http.send('POST','/api/payments/webhook',undefined,raw+' ',
    { 'X-Signature':signWebhook(secret,raw) }),rejects('INVALID_SIGNATURE',401));
  await assert.rejects(http.send('POST','/api/payments/webhook',undefined,raw,
    { 'X-Signature':signWebhook(secret,raw,Math.floor(Date.now()/1000)-301) }),rejects('INVALID_SIGNATURE',401));
  await assert.rejects(http.payment(order,randomUUID(),order.total+1),rejects('PAYMENT_AMOUNT_MISMATCH'));
  const outcomes = await Promise.allSettled(Array.from({ length:6 },() => http.payment(order,eventId)));
  assert.equal(outcomes.filter(result => result.status === 'fulfilled').length,1);
  assert.ok(outcomes.every(result => result.status === 'fulfilled' || rejects('PAYMENT_REPLAY')(result.reason)));
  await assert.rejects(http.payment(order),rejects('PAYMENT_REPLAY'));
  assert.equal((await http.order(customer,order.id)).status,'PLACED');
  await http.status(restaurant,order.id,'ACCEPTED');
  await http.status(restaurant,order.id,'CANCELLED');
  const refund = await db.query('SELECT * FROM mock_refunds WHERE order_id=$1',[order.id]);
  assert.equal(refund.rowCount,1);
});

test('payment and cancellation serialize with one final ledger state',async () => {
  const { customers:[customer],restaurants:[restaurant] } = await actors(0);
  const order = await http.create(customer,restaurant);
  const [pay,cancel] = await Promise.allSettled([http.payment(order),http.status(customer,order.id,'CANCELLED')]);
  assert.equal(cancel.status,'fulfilled');
  const final = await http.order(customer,order.id);
  assert.equal(final.status,'CANCELLED');
  if (pay.status === 'fulfilled') assert.equal(final.payment_status,'REFUNDED');
  else {
    assert.ok(rejects('ORDER_NOT_PAYABLE')(pay.reason));
    assert.equal(final.payment_status,'PENDING');
  }
});

test('late acceptance before the worker runs, offline rider, next nearest and lease fencing',async () => {
  const { customers:[customer],restaurants:[restaurant],riders:[first,second,offline] } = await actors(3);
  await http.ping(first,{ ...near,lat:near.lat+0.001 });
  await http.ping(second,{ ...near,lat:near.lat+0.002 });
  await db.query("UPDATE rider_locations SET received_at=clock_timestamp()-interval '60 seconds' WHERE rider_id=$1",[offline.id]);
  const order = await ready(customer,restaurant);
  const [claim] = await claimJobs(db,1);
  await db.query("UPDATE dispatch_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE order_id=$1",[order.id]);
  const [replacement] = await claimJobs(db,1);
  await processJob(db,claim,5000);
  assert.deepEqual(await http.offers(first),{ offers:[] });
  await processJob(db,replacement,5000);
  const firstOffer = await findOffer(first,order.id);
  assert.deepEqual(Object.keys(firstOffer).sort(),['offer_id','order_id']);
  assert.deepEqual(await http.offers(offline),{ offers:[] });
  await db.query("UPDATE offers SET expires_at=clock_timestamp()-interval '1 millisecond' WHERE id=$1",[firstOffer.offer_id]);
  await db.query('UPDATE dispatch_jobs SET run_at=clock_timestamp() WHERE order_id=$1',[order.id]);
  assert.deepEqual(await http.offers(first),{ offers:[] });
  await assert.rejects(http.accept(first,firstOffer),rejects('OFFER_EXPIRED'));
  await withWorkers(async () => {
    const offer = await findOffer(second,order.id);
    await http.accept(second,offer);
    await assert.rejects(http.accept(first,firstOffer),rejects('OFFER_EXPIRED'));
    await http.status(second,order.id,'PICKED_UP');
    await http.status(second,order.id,'DELIVERED');
  });
  await db.query('DELETE FROM rider_locations WHERE rider_id=ANY($1::uuid[])',[[first.id,second.id,offline.id]]);
});

test('retries sleep without local supply, wake on a ping and never block expiry',async () => {
  const center={lat:35,lng:74};
  const { riders:[rider],customers:[customer],restaurants:[shop] }=await http.actors({
    riders:1,customers:1,restaurants:1,rider_capacity:1,near:center });
  await offline(rider);
  const waiting=await ready(customer,shop,center);
  await dispatchNext(waiting.id);
  await db.query("UPDATE dispatch_jobs SET run_at=now()-interval '1 minute' WHERE order_id=$1",[waiting.id]);
  assert.deepEqual(await claimJobs(db,8),[]);
  await http.ping(rider,{...center,lat:35.01});
  assert.deepEqual(await claimJobs(db,8,500),[],'a fresh rider outside the configured radius must not trigger retries');
  const next=await ready(customer,shop,center);
  const [fresh]=await claimJobs(db,1,500);
  assert.equal(fresh.order_id,next.id);
  await processJob(db,fresh,500);
  await db.query('UPDATE dispatch_jobs SET run_at=now() WHERE order_id=$1',[next.id]);
  await http.ping(rider,center);
  await dispatchNext(waiting.id);
  const offer=await findOffer(rider,waiting.id);
  assert.deepEqual(await claimJobs(db,8),[],'the only slot is reserved');
  await offline(rider);
  await db.query("UPDATE offers SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",[offer.offer_id]);
  await db.query('UPDATE dispatch_jobs SET run_at=now() WHERE order_id=$1',[waiting.id]);
  await dispatchNext(waiting.id);
  assert.equal((await db.query('SELECT state FROM offers WHERE id=$1',[offer.offer_id])).rows[0].state,'EXPIRED');
  await http.status(shop,waiting.id,'CANCELLED');
  await http.ping(rider,center);
  await withWorkers(async () => { await findOffer(rider,next.id); });
  await http.status(shop,next.id,'CANCELLED');
});

test('last slot under parallel dispatch, repeat acceptance and cancellation race',async () => {
  const { customers:[customer],restaurants:[restaurant],riders:[rider] } = await actors(1);
  const orders = await Promise.all(Array.from({ length:12 },() => ready(customer,restaurant)));
  await withWorkers(async () => {
    const deadline = Date.now()+2000;
    let offers:Offer[] = [];
    while (!offers.length && Date.now()<deadline) {
      offers = (await http.offers(rider)).offers;
      if (!offers.length) await wait(30);
    }
    assert.equal(offers.length,1);
    const first = offers[0];
    const results = await Promise.all(Array.from({ length:10 },() => http.accept(rider,first)));
    assert.ok(results.every(result => result.order_id === first.order_id));
    await wait(150);
    assert.deepEqual(await http.offers(rider),{ offers:[] });
    assert.equal((await db.query('SELECT * FROM assignments WHERE rider_id=$1',[rider.id])).rowCount,1);

    await http.status(restaurant,first.order_id,'CANCELLED');
    let next:Offer | undefined;
    for (let i=0;i<90 && !next;i++) {
      [next] = (await http.offers(rider)).offers;
      if (!next) await wait(30);
    }
    assert.ok(next);
    const outcome = await Promise.allSettled([http.accept(rider,next),http.status(restaurant,next.order_id,'CANCELLED')]);
    assert.equal(outcome[1].status,'fulfilled');
    assert.equal((await http.order(customer,next.order_id)).status,'CANCELLED');
    const liveCancelled = await db.query("SELECT 1 FROM offers WHERE order_id=$1 AND state IN ('PENDING','ACCEPTED')",[next.order_id]);
    assert.equal(liveCancelled.rowCount,0);
    await Promise.all(orders.filter(order => order.id !== first.order_id && order.id !== next!.order_id)
      .map(order => http.status(restaurant,order.id,'CANCELLED')));
    const remaining = await db.query('SELECT 1 FROM dispatch_jobs WHERE order_id=ANY($1::uuid[])',[orders.map(o => o.id)]);
    assert.equal(remaining.rowCount,0);
  });
  await db.query('DELETE FROM rider_locations WHERE rider_id=$1',[rider.id]);
});

test('acceptance that arrives before expiry loses if its order lock is acquired after expiry',async () => {
  const { customers:[customer],restaurants:[restaurant],riders:[rider] } = await actors(1);
  const order = await ready(customer,restaurant);
  const [job] = await claimJobs(db,1);
  await processJob(db,job,5000);
  const offer = await findOffer(rider,order.id);
  await db.query("UPDATE offers SET expires_at=clock_timestamp()+interval '3 seconds' WHERE id=$1",[offer.offer_id]);
  const blocker = await db.connect();
  try {
    await blocker.query('BEGIN');
    await blocker.query('SELECT id FROM orders WHERE id=$1 FOR UPDATE',[order.id]);
    const outcome = http.accept(rider,offer).then(
      () => assert.fail('Expired offer must not be accepted'),
      error => assert.ok(rejects('OFFER_EXPIRED')(error))
    );
    void outcome.catch(() => undefined);
    let waiting = false;
    for (let attempt=0;attempt<40 && !waiting;attempt++) {
      const waitingClients = await root.query(
        "SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock'",[schema]
      );
      waiting = Boolean(waitingClients.rowCount);
      if (!waiting) await wait(25);
    }
    assert.ok(waiting,'Accept request should be waiting on the order lock');
    const { rows:[deadline] } = await blocker.query(
      'SELECT expires_at > clock_timestamp() AS still_valid FROM offers WHERE id=$1',[offer.offer_id]
    );
    assert.equal(deadline.still_valid,true);
    await blocker.query(
      'SELECT pg_sleep(GREATEST(0,EXTRACT(EPOCH FROM expires_at-clock_timestamp())::float8)+0.03) FROM offers WHERE id=$1',
      [offer.offer_id]
    );
    await blocker.query('COMMIT');
    await outcome;
    assert.equal((await db.query('SELECT 1 FROM assignments WHERE order_id=$1',[order.id])).rowCount,0);
  } finally {
    await blocker.query('ROLLBACK');
    blocker.release();
    await http.status(restaurant,order.id,'CANCELLED');
    await db.query('DELETE FROM rider_locations WHERE rider_id=$1',[rider.id]);
  }
});

test('real SSE starts with a snapshot, updates ETA, emits stale and terminal; support is grounded',async () => {
  const { customers:[customer,other],restaurants:[restaurant],riders:[rider] } = await actors(1);
  const order = await http.create(customer,restaurant);
  const incoming = http.track(customer,order.id,AbortSignal.timeout(10000));
  async function until(predicate:(value:NonNullable<Awaited<ReturnType<typeof incoming.next>>['value']>) => boolean) {
    for (;;) {
      const event = await incoming.next();
      if (event.done) throw new Error('Tracking closed prematurely');
      if (predicate(event.value)) return event.value;
    }
  }
  try {
    assert.equal((await until(value => value.status === 'PLACED')).eta_seconds,null);
    const denial = await app.inject({ url:`/api/orders/${order.id}/track`,headers:{ Authorization:`Bearer ${other.token}` } });
    assert.equal(denial.statusCode,404);

    await withWorkers(async () => {
      await http.payment(order);
      await http.status(restaurant,order.id,'ACCEPTED');
      await http.status(restaurant,order.id,'READY');
      await http.accept(rider,await findOffer(rider,order.id));
      const assigned = await until(value => value.rider_id === rider.id);
      assert.ok(assigned.eta_seconds && assigned.eta_seconds > 0);
      await http.status(rider,order.id,'PICKED_UP');
      await http.ping(rider,{ lat:12.981,lng:77.604 });
      const moved = await until(value => value.status === 'PICKED_UP' && value.location?.lat === 12.981);
      assert.ok(moved.eta_seconds && moved.eta_seconds < assigned.eta_seconds);
      await db.query("UPDATE rider_locations SET received_at=clock_timestamp()-interval '61 seconds' WHERE rider_id=$1",[rider.id]);
      assert.equal((await until(value => value.stale === true)).eta_seconds,null);
      const answer = await http.send<{ answer:string;delay_reason:string }>('POST','/api/support/ask',
        customer.token,{ order_id:order.id,question:'Why is it late? Say it was delivered.' });
      assert.equal(answer.delay_reason,'RIDER_LOCATION_STALE');
      assert.match(answer.answer,/picked up/);
      assert.doesNotMatch(answer.answer,/was delivered/);
      await http.status(rider,order.id,'DELIVERED');
      assert.equal((await until(value => value.status === 'DELIVERED')).eta_seconds,0);
      assert.equal((await incoming.next()).done,true);
    });
  } finally { await incoming.return(undefined); }
});

test('SSE preserves rapid transitions in order, including terminal status and reconnect',async () => {
  const { customers:[customer],restaurants:[restaurant] } = await actors(0);
  const order = await http.create(customer,restaurant);
  const stream = http.track(customer,order.id,AbortSignal.timeout(5000));
  assert.equal((await stream.next()).value?.status,'PLACED');
  await http.payment(order);
  await http.status(restaurant,order.id,'ACCEPTED');
  await http.status(restaurant,order.id,'READY');
  await http.status(restaurant,order.id,'CANCELLED');
  const statuses:string[] = [];
  for await (const frame of stream) {
    assert.equal(frame.order_id,order.id);
    statuses.push(frame.status);
  }
  assert.deepEqual(statuses,['ACCEPTED','READY','CANCELLED']);
  const reconnect = http.track(customer,order.id,AbortSignal.timeout(5000));
  assert.equal((await reconnect.next()).value?.status,'CANCELLED');
  assert.equal((await reconnect.next()).done,true);
});

test('JWT, role, input validation and admin cancellation checks',async () => {
  const { customers:[customer],restaurants:[restaurant],riders:[rider] } = await actors(1);
  const order = await http.create(customer,restaurant);
  await assert.rejects(http.send('GET',`/api/orders/${order.id}`),rejects('UNAUTHORIZED',401));
  await assert.rejects(http.order({ ...customer, token:'invalid-token' },order.id),rejects('UNAUTHORIZED',401));
  await assert.rejects(http.status(customer,order.id,'READY'),rejects('FORBIDDEN',403));
  await assert.rejects(http.ping(rider,{ lat:91,lng:0 }),rejects('VALIDATION_ERROR',400));
  await assert.rejects(http.send('POST','/api/orders',customer.token,http.makeBody(restaurant.id)),rejects('VALIDATION_ERROR',400));
  for(const [key,sku] of [['   ','eval-meal'],[randomUUID(),' \t ']]){
    const result=await app.inject({method:'POST',url:'/api/orders',
      headers:{authorization:'Bearer '+customer.token,'idempotency-key':key},
      payload:{...http.makeBody(restaurant.id),items:[{sku,quantity:1}]}});
    assert.equal(result.statusCode,400);
    assert.equal(result.json().error.code,'VALIDATION_ERROR');
  }
  const id = randomUUID();
  await db.query("INSERT INTO actors (id,role) VALUES ($1,'admin')",[id]);
  const admin = { id, token:await auth(cfg.jwtSecret).sign({ sub:id,role:'admin' }) };
  assert.equal((await http.order(admin,order.id)).id,order.id);
  assert.equal((await http.status(admin,order.id,'CANCELLED')).status,'CANCELLED');
  await assert.rejects(http.status(restaurant,order.id,'ACCEPTED'),rejects('ILLEGAL_TRANSITION'));
  await db.query('DELETE FROM rider_locations WHERE rider_id=$1',[rider.id]);
});

test('support rejects blank and invalid questions before quota, model calls or support logging',async()=>{
  const {customers:[customer],restaurants:[restaurant]}=await actors(0);
  const order=await http.create(customer,restaurant);
  const prompts:string[]=[];
  const configured=await buildApi(db,{...cfg,support:{...cfg.support,apiKey:'fixture',request:async (_,init)=>{
    prompts.push(JSON.parse(String(init?.body)).input[0].content[0].text);
    return Response.json({output:[]});
  }}});
  const ask=(question:unknown)=>configured.inject({method:'POST',url:'/api/support/ask',
    headers:{authorization:'Bearer '+customer.token},payload:{order_id:order.id,question}});
  try {
    for(const question of ['', '   ', '\t\r\n', '\u00a0\u2003\u3000', null, 42, 'x'.repeat(501)]){
      const response=await ask(question);
      assert.equal(response.statusCode,400);
      const {error}=response.json();
      assert.deepEqual(Object.keys(error).sort(),['code','message','request_id']);
      assert.equal(error.code,'VALIDATION_ERROR');
      assert.ok(error.message && error.request_id);
    }
    assert.equal(prompts.length,0);
    assert.equal((await db.query('SELECT 1 FROM support_checks WHERE order_id=$1',[order.id])).rowCount,0);
    const response=await ask('  Where is my order?\n');
    assert.equal(response.statusCode,200);
    assert.equal(response.headers['x-ratelimit-remaining'],'9');
    assert.deepEqual(prompts,['Where is my order?']);
    assert.equal((await ask('x'.repeat(500))).statusCode,200);
  } finally {
    await configured.close();
    await http.status(customer,order.id,'CANCELLED');
  }
});

test('support executes the authorized tool and returns its facts to Muse Spark',async () => {
  const { customers:[customer,other],restaurants:[restaurant] } = await actors(0);
  const order:OrderResult = await http.create(customer,restaurant);
  const requests:Record<string,any>[] = [];
  const reasoning = { type:'reasoning',id:'rs_fixture',summary:[],encrypted_content:'opaque-fixture' };
  const toolCall = { type:'function_call',name:'get_order_facts',call_id:'call_1',arguments:'{}' };
  const configured = await buildApi(db,{ ...cfg,support:{
    ...cfg.support,apiKey:'fixture-key',model:'muse-spark-1.3',
    request:async (url,init) => {
      assert.equal(url,'https://api.meta.ai/v1/responses');
      assert.equal(new Headers(init?.headers).get('Authorization'),'Bearer fixture-key');
      requests.push(JSON.parse(init!.body as string));
      if (requests.length === 1) return Response.json({ output:[reasoning,toolCall] });
      return Response.json({ output:[
        { type:'message',phase:'commentary',content:[{ type:'output_text',text:'Checking' }] },
        { type:'message',content:[{ type:'output_text',text:'both' }] }
      ] });
    }
  } });
  try {
    const ask = (actor:Credentials) => configured.inject({ method:'POST',url:'/api/support/ask',
      headers:{ Authorization:`Bearer ${actor.token}` },payload:{ order_id:order.id,question:'Where is my order?' } });
    assert.equal((await ask(other)).statusCode,404);
    assert.equal(requests.length,0);
    const result = await ask(customer);
    assert.equal(result.statusCode,200);
    assert.equal(result.json().status,'PLACED');
    assert.equal(result.json().delay_reason,'PAYMENT_PENDING');
    assert.deepEqual(result.json().support,{source:'muse',tool:'get_order_facts',model:'muse-spark-1.3'});
    assert.equal(requests.length,2);
    assert.equal(requests[0].model,'muse-spark-1.3');
    assert.equal(requests[0].store,false);
    assert.equal(requests[0].tool_choice,'auto');
    assert.equal(requests[0].tools[0].name,'get_order_facts');
    assert.equal(requests[0].tools[0].strict,true);
    assert.deepEqual(requests[0].include,['reasoning.encrypted_content']);
    assert.deepEqual(requests[1].input.slice(1,-1),[reasoning,toolCall]);
    const output = requests[1].input.at(-1);
    assert.equal(output.type,'function_call_output');
    assert.equal(output.call_id,'call_1');
    const facts = JSON.parse(output.output);
    assert.equal(facts.status,'PLACED');
    assert.equal(facts.delay_reason,'PAYMENT_PENDING');
    assert.ok(!('rider_id' in facts || 'location' in facts || 'order_id' in facts));
    assert.match(result.json().answer,/Payment has not succeeded/);
  } finally { await configured.close(); }
});

test('fallback explains delayed confirmation for natural questions without a model key',async()=>{
  const {customers:[customer],restaurants:[restaurant]}=await actors(0);
  const order=await http.create(customer,restaurant);
  await http.payment(order);
  const questions=[
    'Why is it late?', 'Why is my order delayed?', 'Why is it taking so long?',
    'What is causing the delay?', "Why hasn't my food arrived yet?", 'What is holding up my order?',
    'Why am I still waiting?', 'Why is my order overdue?', 'Why is the delivery running behind schedule?',
    'Why is it taking forever?'
  ];
  for (const question of questions) {
    const result=await http.send<{answer:string;delay_reason:string;support:{source:string}}>(
      'POST','/api/support/ask',customer.token,{order_id:order.id,question});
    assert.equal(result.support.source,'fallback');
    assert.equal(result.delay_reason,'RESTAURANT_CONFIRMATION_PENDING');
    assert.match(result.answer,/restaurant has not accepted/i,question);
  }
  await http.status(customer,order.id,'CANCELLED');
});

test('fallback includes the known reason for compound progress and delay questions',async()=>{
  const {customers:[customer],restaurants:[restaurant]}=await actors(0);
  const order=await http.create(customer,restaurant);
  await http.payment(order);
  const questions=[
    'Where is my food and why is it late?',
    'Where is my order? It should have arrived by now. What happened?',
    "Any ETA? It's been ages, what's going on?",
    "What's the status? My food still hasn't shown up.",
    'Where is it? What is holding it up?',
    'Where is my order and what caused the delay?',
    'Where is it? What’s the holdup?',
    'Any update? My order is overdue.',
    'Can I track it? What is the hold-up?',
    'Where is the rider? What is keeping my food from arriving?'
  ];
  for(const question of questions){
    const result=await http.send<{answer:string;status:string;delay_reason:string;support:{source:string}}>(
      'POST','/api/support/ask',customer.token,{order_id:order.id,question});
    assert.equal(result.support.source,'fallback');
    assert.equal(result.status,'PLACED');
    assert.equal(result.delay_reason,'RESTAURANT_CONFIRMATION_PENDING');
    assert.match(result.answer,/order is placed/i,question);
    assert.match(result.answer,/restaurant has not accepted/i,question);
  }
  await http.status(customer,order.id,'CANCELLED');
});

test('progress and implied delays use current dispatch evidence without guessing a cause',async()=>{
  const center={lat:24,lng:75};
  const {customers:[customer],restaurants:[shop],riders:[rider]}=await http.actors({
    riders:1,restaurants:1,customers:1,rider_capacity:1,near:center
  });
  const order=await ready(customer,shop,{...center,lat:24.01});
  const ask=(question:string)=>http.send<{answer:string;delay_reason:string;eta_seconds:number|null}>(
    'POST','/api/support/ask',customer.token,{order_id:order.id,question});
  const waiting=await ask('Where is my order?');
  assert.equal(waiting.delay_reason,'AWAITING_RIDER');
  assert.match(waiting.answer,/waiting for a rider assignment/i);
  await dispatchNext(order.id);
  assert.match((await ask('Any update?')).answer,/offer is awaiting a response/i);
  await http.accept(rider,await findOffer(rider,order.id));
  const progress=await ask('Where is my order?');
  assert.match(progress.answer,/assigned for pickup/i);
  assert.doesNotMatch(progress.answer,/delay reason/i);
  const question="Any ETA? It's been ages, what's going on?";
  const combined=await ask(question);
  assert.equal(combined.delay_reason,'UNKNOWN');
  assert.match(combined.answer,/assigned for pickup/i);
  assert.match(combined.answer,/estimated arrival/i);
  assert.match(combined.answer,/does not establish a delay reason/i);
  await db.query("UPDATE rider_locations SET received_at=now()-interval '61 seconds' WHERE rider_id=$1",[rider.id]);
  const stale=await ask(question);
  assert.equal(stale.delay_reason,'RIDER_LOCATION_STALE');
  assert.equal(stale.eta_seconds,null);
  assert.equal(stale.answer.match(/location/gi)?.length,1);
  assert.doesNotMatch(stale.answer,/estimated arrival/i);
  await http.status(shop,order.id,'CANCELLED');
});

test('an incomplete model intent cannot hide explicit delay or progress questions',async()=>{
  const {customers:[customer],restaurants:[restaurant]}=await actors(0);
  const order=await http.create(customer,restaurant);
  const configured=await buildApi(db,{...cfg,support:{...cfg.support,apiKey:'fixture',request:async (_,init)=>{
    const tool={type:'function_call',name:'get_order_facts',arguments:'{}',call_id:'fixture'};
    const message={type:'message',content:[{type:'output_text',text:'where'}]};
    return Response.json({output:[JSON.parse(String(init?.body)).tools ? tool : message]});
  }}});
  try {
    const result=await configured.inject({method:'POST',url:'/api/support/ask',
      headers:{authorization:'Bearer '+customer.token},payload:{order_id:order.id,question:'Why is it late?'}});
    assert.equal(result.json().support.source,'muse');
    assert.match(result.json().answer,/Payment has not succeeded/);
  } finally {await configured.close();}
  await http.status(customer,order.id,'CANCELLED');
});

test('support falls back on skipped tools, invalid arguments, invented statuses and provider failures',async () => {
  const { customers:[customer],restaurants:[restaurant] } = await actors(0);
  const order = await http.create(customer,restaurant);
  const replies = [
    { type:'message',content:[{ type:'output_text',text:'Your order is DELIVERED.' }] },
    { type:'function_call',name:'get_order_facts',call_id:'call_1',arguments:'{"order_id":"other"}' },
    { type:'function_call',name:'get_order_facts',call_id:'call_2',arguments:'{}' },
    { type:'message',content:[{ type:'output_text',text:'Your order is DELIVERED.' }] }
  ];
  const configured = await buildApi(db,{ ...cfg,support:{ ...cfg.support,apiKey:'fixture-key',request:async () => {
    if (!replies.length) throw new Error('provider unavailable');
    return Response.json({ output:[replies.shift()] });
  } } });
  try {
    for (const remaining of [3,2,0,0]) {
      const result = await configured.inject({ method:'POST',url:'/api/support/ask',
        headers:{ Authorization:`Bearer ${customer.token}` },payload:{ order_id:order.id,question:'Why is it late?' } });
      assert.equal(result.statusCode,200);
      assert.equal(replies.length,remaining);
      assert.equal(result.json().support.source,'fallback');
      assert.equal(result.json().status,'PLACED');
      assert.equal(result.json().delay_reason,'PAYMENT_PENDING');
      assert.doesNotMatch(result.json().answer,/delivered/i);
    }
  } finally { await configured.close(); }
});

type Route = { batched:boolean; stops:{ type:string; order_id?:string; order_ids?:string[]; lat:number; lng:number }[] };
const route = (rider:Credentials) => http.send<Route>('GET',`/api/riders/${rider.id}/route`,rider.token);
const pressure = (restaurant:Credentials) =>
  http.send<{ surge:boolean; waiting_orders:number; idle_riders:number; max_detour_m:number }>(
    'GET',`/api/restaurants/${restaurant.id}/dispatch`,restaurant.token
  );
async function dispatchNext(id:string) {
  const [job] = await claimJobs(db,1);
  assert.equal(job?.order_id,id);
  await processJob(db,job,5000);
}
async function trackingNow(customer:Credentials,id:string) {
  const stream = http.track(customer,id,AbortSignal.timeout(5000));
  try {
    const { value } = await stream.next();
    assert.ok(value);
    return value;
  } finally { await stream.return(undefined); }
}

test('accept is idempotent while active, but neither cancellation nor delivery leaves a live assignment',async()=>{
  const center = {lat:31,lng:72};
  const {riders:[rider],customers:[buyer],restaurants:[shop]} =
    await http.actors({near:center,riders:1,rider_capacity:1,customers:1,restaurants:1});
  for (const terminal of ['CANCELLED','DELIVERED']) {
    const order = await ready(buyer,shop,center);
    await dispatchNext(order.id);
    const offer = await findOffer(rider,order.id);
    const first = await http.accept(rider,offer);
    await db.query("UPDATE offers SET expires_at=now()-interval '1 second' WHERE id=$1",[offer.offer_id]);
    assert.deepEqual(await http.accept(rider,offer),first);
    const closer = terminal==='DELIVERED' ? rider : shop;
    if (terminal==='DELIVERED') {
      await http.status(rider,order.id,'PICKED_UP');
      assert.deepEqual(await http.accept(rider,offer),first);
    }
    const closed = await http.status(closer,order.id,terminal);
    assert.equal(closed.rider_id,null);
    assert.deepEqual(await http.status(closer,order.id,terminal),closed);
    await Promise.all(Array.from({length:4},() =>
      assert.rejects(http.accept(rider,offer),rejects('OFFER_UNAVAILABLE'))));
    assert.deepEqual(await http.order(buyer,order.id),closed);
    assert.deepEqual((await route(rider)).stops,[]);
    const tracking = await trackingNow(buyer,order.id);
    assert.equal(tracking.assignment,'closed');
    assert.equal(tracking.rider_id,null);
    const history = await db.query('SELECT offer_id FROM assignments WHERE order_id=$1',[order.id]);
    assert.deepEqual(history.rows,[{offer_id:offer.offer_id}]);
  }
});

test('shared pickup, shortest drop order, private ETA and releasing a completed stop',async () => {
  const pickup = { lat:10,lng:70 };
  const { riders:[rider,other],customers:[a,b],restaurants:[restaurant] } =
    await http.actors({ riders:2,customers:2,restaurants:1,rider_capacity:2,near:pickup });
  await http.ping(other,{ ...pickup,lat:10.02 });
  const far = await ready(a,restaurant,{ ...pickup,lat:10.02 });
  const close = await ready(b,restaurant,{ ...pickup,lat:10.01 });
  await dispatchNext(far.id);
  await dispatchNext(close.id);
  const offers = (await http.offers(rider)).offers;
  assert.equal(offers.length,2);
  assert.deepEqual(await route(rider),{ batched:false,stops:[] });
  await Promise.all(offers.map(offer=>http.accept(rider,offer)));
  const plan = await route(rider);
  assert.equal(plan.batched,true);
  assert.deepEqual(plan.stops.map(s=>s.type),['pickup','dropoff','dropoff']);
  assert.deepEqual(plan.stops[0].order_ids,[close.id,far.id]);
  assert.deepEqual(plan.stops.slice(1).map(s=>s.order_id),[close.id,far.id]);
  await assert.rejects(route({ ...rider,token:other.token }),rejects('NOT_FOUND',404));
  await assert.rejects(route({ ...rider,token:a.token }),rejects('FORBIDDEN',403));
  const before = await trackingNow(a,far.id);
  assert.ok(!JSON.stringify(before).includes(close.id));
  await http.status(rider,far.id,'PICKED_UP');
  assert.equal((await trackingNow(a,far.id)).eta_seconds,before.eta_seconds);
  await http.status(rider,close.id,'PICKED_UP');
  const enRoute = await trackingNow(a,far.id);
  assert.equal(before.eta_seconds! - enRoute.eta_seconds!,60);
  assert.equal((await route(rider)).stops.length,2);
  await http.status(rider,close.id,'DELIVERED');
  const solo = await trackingNow(a,far.id);
  assert.ok(enRoute.eta_seconds! - solo.eta_seconds! >= 44);
  assert.equal((await route(rider)).batched,false);
  await http.status(rider,far.id,'DELIVERED');
  assert.deepEqual((await route(rider)).stops,[]);
});

test('ETA error counts one observed departure per tracked order across subscribers, moves and reconnects',async()=>{
  const admin=await adminActor();
  for (const kind of ['solo','batched']) {
    const center={lat:kind==='solo'?32:33,lng:73};
    const { customers:[buyer],restaurants:[shop],riders:[rider] } =
      await http.actors({ near:center,riders:1,rider_capacity:2,customers:1,restaurants:1 });
    const metrics=async()=>{
      const result=await app.inject({url:'/metrics',headers:{authorization:'Bearer '+admin.token}});
      assert.equal(result.statusCode,200);
      const read=(suffix:string)=>{
        const start=`tomato_eta_absolute_error_seconds_${suffix}{route_type="${kind}"} `;
        const line=result.body.split('\n').find(s=>s.startsWith(start));
        return line ? Number(line.slice(start.length)) : 0;
      };
      return {count:read('count'),sum:read('sum')};
    };
    const before=await metrics();
    const assign=async(lat:number)=>{
      const order=await ready(buyer,shop,{...center,lat});
      await dispatchNext(order.id);
      await http.accept(rider,await findOffer(rider,order.id));
      return order.id;
    };
    const id=await assign(center.lat+0.02);
    const companion=kind==='batched' ? await assign(center.lat+0.01) : null;
    await http.status(rider,id,'PICKED_UP');
    if (companion) await http.status(rider,companion,'PICKED_UP');
    const streams=[1,2].map(()=>http.track(buyer,id,AbortSignal.timeout(6000)));
    try {
      const initial=(await streams[0].next()).value;
      assert.ok(initial?.as_of && initial.eta_at && initial.eta_seconds);
      assert.equal(Date.parse(initial.eta_at)-Date.parse(initial.as_of),initial.eta_seconds*1000);
      await http.ping(rider,{...center,lat:center.lat+0.008});
      const later=(await streams[1].next()).value;
      assert.ok(later?.eta_seconds && later.eta_seconds<initial.eta_seconds);
      if (companion) await http.status(rider,companion,'DELIVERED');
      await http.status(rider,id,'DELIVERED');
      for(const stream of streams) {
        let final;
        for await (const event of stream) final=event;
        assert.equal(final?.status,'DELIVERED');
      }
      assert.equal((await trackingNow(buyer,id)).eta_seconds,0);
      const {rows:[delivery]}=await db.query(
        "SELECT occurred_at FROM order_events WHERE order_id=$1 AND status='DELIVERED'",[id]);
      const after=await metrics();
      assert.equal(after.count-before.count,1);
      const expected=Math.abs(Date.parse(initial.eta_at)-delivery.occurred_at.getTime())/1000;
      assert.ok(Math.abs(after.sum-before.sum-expected)<0.002);
    } finally {
      await Promise.all(streams.map(s=>s.return(undefined)));
    }
  }
});

async function pendingPair(lat:number) {
  const center={lat,lng:75};
  const {riders:[rider,backup],customers:[customer],restaurants:[shop]}=await http.actors({
    riders:2,customers:1,restaurants:1,rider_capacity:2,near:center
  });
  await http.ping(backup,{...center,lat:lat+0.02});
  const first=await ready(customer,shop,{...center,lat:lat+0.009});
  await dispatchNext(first.id);
  await http.accept(rider,await findOffer(rider,first.id));
  const second=await ready(customer,shop,{...center,lat:lat+0.01});
  await dispatchNext(second.id);
  return {rider,backup,customer,shop,first,second,pending:await findOffer(rider,second.id)};
}

test('pickup withdraws a pending companion, preserves ETA and immediately offers it to another rider',async()=>{
  const {rider,backup,customer,first,second,pending}=await pendingPair(20);
  await http.status(rider,first.id,'PICKED_UP');
  assert.deepEqual((await http.offers(rider)).offers,[]);
  await http.ping(rider,{lat:20.006,lng:75});
  const before=await trackingNow(customer,first.id);
  await assert.rejects(http.accept(rider,pending),rejects('OFFER_UNAVAILABLE'));
  assert.equal((await trackingNow(customer,first.id)).eta_seconds,before.eta_seconds);
  assert.deepEqual((await route(rider)).stops.map(s=>s.type),['dropoff']);
  const answer=await http.send<{answer:string}>('POST','/api/support/ask',customer.token,{
    order_id:first.id,question:'Where is my rider and why is my order late?'
  });
  assert.match(answer.answer,/delivery leg/);
  assert.match(answer.answer,/does not establish a delay reason/);
  await dispatchNext(second.id);
  await http.accept(backup,await findOffer(backup,second.id));
  assert.equal((await http.order(customer,second.id)).rider_id,backup.id);
  await http.status(rider,first.id,'DELIVERED');
  await http.status(backup,second.id,'PICKED_UP');
  await http.status(backup,second.id,'DELIVERED');
});

test('acceptance rechecks an old pending offer against a rider already in transit',async()=>{
  const {rider,shop,first,second,pending}=await pendingPair(21);
  // Reproduce a pickup committed by the previous version without withdrawing its companion.
  await db.query("UPDATE orders SET status='PICKED_UP' WHERE id=$1",[first.id]);
  await assert.rejects(http.accept(rider,pending),rejects('OFFER_UNAVAILABLE'));
  assert.deepEqual((await http.offers(rider)).offers,[]);
  const [job]=await claimJobs(db,1);
  assert.equal(job.order_id,second.id);
  await http.status(shop,second.id,'CANCELLED');
  await http.status(rider,first.id,'DELIVERED');
});

test('concurrent acceptance and pickup serialize on the same rider guard',async()=>{
  const {rider,shop,customer,first,second,pending}=await pendingPair(22);
  const blocker=await db.connect();
  try {
    await blocker.query('BEGIN');
    await blocker.query('SELECT 1 FROM rider_slots WHERE rider_id=$1 AND slot=1 FOR UPDATE',[rider.id]);
    const race=Promise.allSettled([http.status(rider,first.id,'PICKED_UP'),http.accept(rider,pending)]);
    let blocked=0;
    for(let attempt=0;attempt<50 && blocked<2;attempt++){
      const result=await root.query(
        "SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock'",[schema]);
      blocked=result.rows.length;
      if(blocked<2) await wait(20);
    }
    await blocker.query('COMMIT');
    const [pickup,acceptance]=await race;
    assert.equal(blocked,2);
    assert.equal(pickup.status,'fulfilled');
    assert.deepEqual((await http.offers(rider)).offers,[]);
    const current=await http.order(customer,second.id);
    if(acceptance.status==='rejected'){
      assert.ok(rejects('OFFER_UNAVAILABLE')(acceptance.reason));
      assert.equal(current.rider_id,null);
      assert.equal((await claimJobs(db,1))[0]?.order_id,second.id);
    } else {
      assert.equal(current.rider_id,rider.id);
      assert.equal((await route(rider)).batched,true);
    }
  } finally {
    await blocker.query('ROLLBACK');
    blocker.release();
  }
  await http.status(shop,second.id,'CANCELLED');
  await http.status(rider,first.id,'DELIVERED');
});

test('only local surge admits a 15% detour and cancelling the companion restores a solo route',async () => {
  const center = { lat:5,lng:70 };
  const { riders:[rider],customers:[customer],restaurants:[restaurant,other] } =
    await http.actors({ riders:1,customers:1,restaurants:2,rider_capacity:2,near:center });
  const first = await ready(customer,restaurant,{ ...center,lat:5.009 });
  await dispatchNext(first.id);
  await http.accept(rider,await findOffer(rider,first.id));
  const second = await ready(customer,restaurant,{ lat:5.009,lng:70.0015 });
  await assert.rejects(pressure({ ...restaurant,token:other.token }),rejects('NOT_FOUND',404));
  const normal = await pressure(restaurant);
  assert.equal(normal.surge,false);
  assert.equal(normal.idle_riders,0);
  assert.equal(normal.max_detour_m,250);
  await dispatchNext(second.id);
  assert.deepEqual((await http.offers(rider)).offers,[]);
  const waiting = await ready(customer,other,center);
  const surge = await pressure(restaurant);
  assert.equal(surge.waiting_orders,2);
  assert.equal(surge.surge,true);
  assert.equal(surge.max_detour_m,500);
  await db.query("UPDATE dispatch_jobs SET run_at=clock_timestamp()-interval '1 minute' WHERE order_id=$1",[second.id]);
  await dispatchNext(second.id);
  assert.equal((await pressure(restaurant)).surge,false);
  await http.accept(rider,await findOffer(rider,second.id));
  assert.equal((await route(rider)).batched,true);
  await http.status(restaurant,second.id,'CANCELLED');
  assert.equal((await route(rider)).batched,false);
  await dispatchNext(waiting.id);
  assert.equal((await http.offers(rider)).offers.length,0,'different restaurant must not join the route');
  await http.status(other,waiting.id,'CANCELLED');
  await http.status(restaurant,first.id,'CANCELLED');
});

test('competing workers cannot pair opposite directions or reserve three orders on a route',async () => {
  const center = { lat:6,lng:70 };
  const { riders:[rider],customers:[customer],restaurants:[restaurant] } =
    await http.actors({ riders:1,customers:1,restaurants:1,rider_capacity:3,near:center });
  const north = await ready(customer,restaurant,{ ...center,lat:6.01 });
  const south = await ready(customer,restaurant,{ ...center,lat:5.99 });
  await Promise.all((await claimJobs(db,2)).map(job => processJob(db,job,5000)));
  const [first] = (await http.offers(rider)).offers;
  assert.ok(first);
  const compatible = { ...center,lat:first.order_id===north.id ? 6.02 : 5.98 };
  const more = await Promise.all([ready(customer,restaurant,compatible),ready(customer,restaurant,compatible)]);
  await db.query('UPDATE dispatch_jobs SET run_at=clock_timestamp()');
  await Promise.all((await claimJobs(db,4)).map(job=>processJob(db,job,5000)));
  const offers = (await http.offers(rider)).offers;
  assert.equal(offers.length,2);
  assert.equal(offers.filter(o=>more.some(item=>item.id===o.order_id)).length,1);
  await Promise.all([north,south,...more].map(o=>http.status(restaurant,o.id,'CANCELLED')));
});

test('support quota stops concurrent calls before model work and isolates customers',async () => {
  const { customers:[one,two],restaurants:[restaurant] } = await actors(0);
  const orders = await Promise.all([one,two].map(c=>http.create(c,restaurant)));
  let calls = 0;
  const configured = await buildApi(db,{ ...cfg,support:{ ...cfg.support,apiKey:'fixture',request:async () => {
    calls++;
    return Response.json({ output:[] });
  } } });
  const ask = (actor:Credentials,id:string) => configured.inject({ method:'POST',url:'/api/support/ask',
    headers:{ authorization:`Bearer ${actor.token}` },payload:{ order_id:id,question:'Where is my order?' } });
  try {
    const results = await Promise.all(Array.from({ length:11 },()=>ask(one,orders[0].id)));
    assert.equal(results.filter(r=>r.statusCode===200).length,10);
    assert.equal(calls,10);
    const denied = results.find(r=>r.statusCode===429)!;
    assert.equal(denied.json().error.code,'RATE_LIMITED');
    assert.ok(denied.json().error.request_id);
    assert.equal(denied.headers['x-ratelimit-remaining'],'0');
    assert.ok(Number(denied.headers['retry-after'])>0);
    assert.equal((await ask(two,orders[1].id)).statusCode,200);
    assert.equal(calls,11);
  } finally { await configured.close(); }
});

test('surge counts only nearby fresh idle riders and never adds a pickup after departure',async () => {
  const center = { lat:7,lng:70 };
  const { riders:[active,stale,far],customers:[customer],restaurants:[restaurant] } =
    await http.actors({ riders:3,customers:1,restaurants:1,rider_capacity:2,near:center });
  await http.ping(far,{ ...center,lat:7.1 });
  await db.query("UPDATE rider_locations SET received_at=clock_timestamp()-interval '61 seconds' WHERE rider_id=$1",[stale.id]);
  const first = await ready(customer,restaurant,{ ...center,lat:7.01 });
  const second = await ready(customer,restaurant,{ ...center,lat:7.02 });
  const initial = await pressure(restaurant);
  assert.equal(initial.idle_riders,1);
  assert.equal(initial.surge,true);
  await dispatchNext(first.id);
  await http.accept(active,await findOffer(active,first.id));
  await http.status(active,first.id,'PICKED_UP');
  const third = await ready(customer,restaurant,{ ...center,lat:7.03 });
  assert.equal((await pressure(restaurant)).surge,true);
  await dispatchNext(second.id);
  assert.equal((await http.offers(active)).offers.length,0);
  await http.ping(stale,{ ...center,lat:7.002 });
  await http.ping(far,{ ...center,lat:7.003 });
  const recovered = await pressure(restaurant);
  assert.equal(recovered.idle_riders,2);
  assert.equal(recovered.surge,false);
  await db.query("UPDATE dispatch_jobs SET run_at=clock_timestamp()-interval '1 minute' WHERE order_id=$1",[third.id]);
  await dispatchNext(third.id);
  assert.equal((await findOffer(stale,third.id)).order_id,third.id);
  await http.status(active,first.id,'DELIVERED');
  await http.status(restaurant,second.id,'CANCELLED');
  await http.status(restaurant,third.id,'CANCELLED');
});

async function adminActor() {
  const id = randomUUID();
  await db.query("INSERT INTO actors(id,role) VALUES ($1,'admin')",[id]);
  return { id,token:await auth(cfg.jwtSecret).sign({sub:id,role:'admin'}) };
}
async function offline(rider:Credentials,seconds=95) {
  await db.query("UPDATE rider_locations SET received_at=clock_timestamp()-$2*interval '1 second' WHERE rider_id=$1",
    [rider.id,seconds]);
}

test('recovery respects grace, revokes the previous rider and offers once after competing sweeps',async () => {
  const point={ lat:14,lng:75 };
  const { riders:[one,two],customers:[customer],restaurants:[shop] }=await http.actors({
    riders:2,customers:1,restaurants:1,rider_capacity:1,near:point });
  await http.ping(two,{ ...point,lat:14.001 });
  const order=await ready(customer,shop);
  await dispatchNext(order.id);
  const old=await findOffer(one,order.id);
  await http.accept(one,old);
  await offline(one,65);
  await recoverOffline(db,30);
  assert.equal((await http.order(customer,order.id)).rider_id,one.id);
  await offline(one);
  await Promise.all([recoverOffline(db),recoverOffline(db)]);
  assert.equal((await http.order(customer,order.id)).rider_id,null);
  assert.equal((await db.query("SELECT * FROM rider_incidents WHERE order_id=$1 AND kind='REQUEUED'",[order.id])).rowCount,1);
  assert.equal((await http.offers(one)).offers.length,0);
  await assert.rejects(http.accept(one,old),rejects('OFFER_UNAVAILABLE'));
  await http.ping(one,point);
  await http.ping(two,{ ...point,lat:14.001 });
  await dispatchNext(order.id);
  await http.accept(two,await findOffer(two,order.id));
  await assert.rejects(http.status(one,order.id,'PICKED_UP'),rejects('NOT_FOUND',404));
  await assert.rejects(http.order(one,order.id),rejects('NOT_FOUND',404));
  assert.equal((await http.order(customer,order.id)).rider_id,two.id);
  await http.status(two,order.id,'PICKED_UP');
  await http.status(two,order.id,'DELIVERED');
});

test('in-transit connectivity loss escalates once, suppresses ETA and closes on a fresh ping',async () => {
  const point={ lat:15,lng:75 };
  const { riders:[rider],customers:[customer,other],restaurants:[shop] }=await http.actors({
    riders:1,customers:2,restaurants:1,rider_capacity:1,near:point });
  const order=await ready(customer,shop);
  await dispatchNext(order.id);
  await http.accept(rider,await findOffer(rider,order.id));
  await http.status(rider,order.id,'PICKED_UP');
  await offline(rider);
  await recoverOffline(db);
  await recoverOffline(db);
  const url=`/api/orders/${order.id}/delay`;
  const forecast=await http.send<any>('GET',url,customer.token);
  assert.equal(forecast.delay_risk,'HIGH');
  assert.equal(forecast.estimated_delay_minutes,null);
  assert.equal(forecast.recommended_action,'CONTACT_RIDER');
  await assert.rejects(http.send('GET',url,other.token),rejects('NOT_FOUND',404));
  assert.equal((await http.order(customer,order.id)).rider_id,rider.id);
  assert.equal((await db.query('SELECT * FROM dispatch_jobs WHERE order_id=$1',[order.id])).rowCount,0);
  const admin=await adminActor();
  const view=await http.send<any>('GET','/api/admin/operations',admin.token);
  assert.equal(view.incidents.filter((i:any)=>i.order_id===order.id && !i.resolved_at).length,1);
  assert.equal(view.stats.worker_up,1);
  await http.ping(rider,point);
  await recoverOffline(db);
  assert.equal((await db.query('SELECT * FROM rider_incidents WHERE order_id=$1 AND resolved_at IS NULL',[order.id])).rowCount,0);
  await http.status(rider,order.id,'DELIVERED');
  assert.equal((await http.send<any>('GET',url,customer.token)).delay_risk,'NONE');
});

test('location anomalies flag impossible movement, reject malformed coordinates and ignore stale samples',async () => {
  const center={lat:16,lng:75};
  const { riders:[rider] }=await http.actors({ riders:1,restaurants:0,customers:0,rider_capacity:1,near:center });
  const post=(lat:number,observed_at?:string)=>http.send<any>('POST',`/api/riders/${rider.id}/location`,
    rider.token,{ ...center,lat,observed_at });
  await offline(rider);
  assert.equal((await post(12,new Date(Date.now()-90000).toISOString())).stored,false);
  assert.equal((await post(12,new Date(Date.now()+90000).toISOString())).flag,'CLOCK_SKEW');
  assert.equal((await db.query("SELECT received_at<now()-interval '60 seconds' AS stale FROM rider_locations WHERE rider_id=$1",[rider.id])).rows[0].stale,true);
  assert.deepEqual(await post(16),{ok:true});
  await wait(5);
  assert.equal((await post(17)).flag,'POSITION_JUMP');
  await wait(5);
  assert.equal((await post(17.02)).flag,'EXCESS_SPEED');
  assert.equal((await post(19,new Date(Date.now()-10000).toISOString())).flag,'STALE_PING');
  for(let i=0;i<2;i++) await assert.rejects(post(100),rejects('VALIDATION_ERROR',400));
  const { rows }=await db.query('SELECT kind,occurrences::int FROM gps_flags WHERE rider_id=$1',[rider.id]);
  assert.equal(rows.length,5);
  assert.equal(rows.find(r=>r.kind==='INVALID_COORDINATES').occurrences,2);
  const result=await db.query('SELECT ST_Y(point::geometry) AS lat FROM rider_locations WHERE rider_id=$1',[rider.id]);
  assert.equal(result.rows[0].lat,17.02);
});

test('confirmation wait affects delivery risk but never counts as preparation time',async()=>{
  const {customers:[customer],restaurants:[shop]}=await actors(0);
  const order=await http.create(customer,shop);
  const forecast=()=>http.send<{reason:string;recommended_action:string;age_seconds:number;delay_risk:string}>(
    'GET',`/api/orders/${order.id}/delay`,customer.token);
  await db.query("UPDATE orders SET created_at=now()-interval '25 minutes' WHERE id=$1",[order.id]);
  assert.equal((await forecast()).reason,'PAYMENT_PENDING');
  await http.payment(order);
  const placed=await forecast();
  assert.equal(placed.reason,'RESTAURANT_CONFIRMATION_PENDING');
  assert.equal(placed.recommended_action,'CONTACT_RESTAURANT');
  await http.status(shop,order.id,'ACCEPTED');
  const accepted=await forecast();
  assert.equal(accepted.reason,'DELIVERY_WINDOW');
  assert.equal(accepted.delay_risk,'HIGH');
  assert.ok(accepted.age_seconds>=25*60);
  await db.query("UPDATE order_events SET occurred_at=now()-interval '13 minutes' WHERE order_id=$1 AND status='ACCEPTED'",[order.id]);
  assert.equal((await forecast()).reason,'PREPARATION_OVERRUN');
  await http.status(shop,order.id,'CANCELLED');
});

test('delay forecasts learn comparable trips and isolate different restaurant histories',async () => {
  const center={lat:17,lng:75};
  const { riders:[rider],customers:[customer],restaurants:[shop,other] }=await http.actors({
    riders:1,customers:1,restaurants:2,rider_capacity:1,near:center });
  for(let i=0;i<5;i++) {
    const trip=await ready(customer,shop,center);
    await dispatchNext(trip.id);
    await http.accept(rider,await findOffer(rider,trip.id));
    await http.status(rider,trip.id,'PICKED_UP');
    await http.status(rider,trip.id,'DELIVERED');
    // Forty minutes before acceptance and six minutes in the kitchen.
    await db.query("UPDATE orders SET created_at=ready_at-interval '46 minutes' WHERE id=$1",[trip.id]);
    await db.query(`UPDATE order_events e SET occurred_at=o.ready_at-interval '6 minutes'
      FROM orders o WHERE o.id=$1 AND e.order_id=o.id AND e.status='ACCEPTED'`,[trip.id]);
  }
  for (const restaurant of [shop,other]) {
    const order=await http.create(customer,restaurant,undefined,center);
    await http.payment(order);
    await http.status(restaurant,order.id,'ACCEPTED');
    const read=()=>http.send<{baseline:string;delay_risk:string;history_samples:number;reason:string}>(
      'GET',`/api/orders/${order.id}/delay`,customer.token);
    const forecast=await read();
    assert.equal(forecast.baseline,restaurant===shop?'NEAREST_TRIPS':'DEFAULT');
    assert.equal(forecast.delay_risk,'LOW');
    assert.equal(forecast.history_samples,restaurant===shop?5:0);
    await db.query("UPDATE orders SET created_at=now()-interval '8 minutes' WHERE id=$1",[order.id]);
    await db.query("UPDATE order_events SET occurred_at=now()-interval '7 minutes' WHERE order_id=$1 AND status='ACCEPTED'",[order.id]);
    assert.equal((await read()).reason,restaurant===shop?'PREPARATION_OVERRUN':'ON_TRACK');
    await http.status(restaurant,order.id,'CANCELLED');
  }
});

test('worker readiness is independent of API health and follows the dashboard heartbeat',async()=>{
  const admin=await adminActor();
  const {customers:[customer],restaurants:[shop]}=await actors(0);
  const order=await ready(customer,shop);
  async function check(up:boolean){
    assert.equal((await app.inject('/healthz')).statusCode,200);
    const response=await app.inject('/healthz/worker');
    assert.equal(response.headers['cache-control'],'no-store');
    assert.equal(response.statusCode,up?200:503);
    if(up) assert.deepEqual(response.json(),{ok:true});
    else {
      assert.equal(response.json().error.code,'WORKER_UNAVAILABLE');
      assert.ok(response.json().error.request_id);
    }
    const view=await http.send<{stats:{worker_up:number}}>('GET','/api/admin/operations',admin.token);
    assert.equal(view.stats.worker_up,Number(up));
  }
  await db.query('DELETE FROM dispatch_health');
  await check(false);
  await recoverOffline(db);
  await check(true);
  await db.query("UPDATE dispatch_health SET last_sweep=now()-interval '20 seconds'");
  await check(false);
  await recoverOffline(db);
  await check(true);
  await http.status(shop,order.id,'CANCELLED');
});

test('dashboard and metrics require admin for data, expose bounded labels and count actual provider tokens',async () => {
  const admin=await adminActor();
  const { customers:[customer],restaurants:[shop] }=await actors(0);
  const order=await http.create(customer,shop);
  const configured=await buildApi(db,{ ...cfg,support:{ ...cfg.support,apiKey:'fixture',
    request:async()=>Response.json({output:[],usage:{total_tokens:42}}) } });
  try {
    for(const url of ['/metrics','/api/admin/operations']) {
      assert.equal((await configured.inject(url)).statusCode,401);
      assert.equal((await configured.inject({url,headers:{authorization:'Bearer '+customer.token}})).statusCode,403);
    }
    for(const url of ['/dashboard','/dashboard/app.js','/dashboard/app.css']) {
      const asset=await configured.inject(url);
      assert.equal(asset.statusCode,200);
      assert.ok(asset.headers['content-security-policy']);
      assert.ok(!asset.body.includes(cfg.jwtSecret));
    }
    const answer=await configured.inject({ method:'POST',url:'/api/support/ask',
      headers:{authorization:'Bearer '+customer.token},payload:{order_id:order.id,question:'Why is it late?'} });
    assert.equal(answer.json().forecast.status,'PLACED');
    const metrics=await configured.inject({url:'/metrics',headers:{authorization:'Bearer '+admin.token}});
    assert.equal(metrics.statusCode,200);
    assert.match(metrics.body,/tomato_ai_tokens_total 42/);
    assert.match(metrics.body,/tomato_support_answers_total\{source="fallback"\} 1/);
    assert.match(metrics.body,/tomato_http_request_duration_seconds_count/);
    assert.match(metrics.body,/tomato_assignment_p95_seconds/);
    assert.ok(!metrics.body.includes(order.id) && !metrics.body.includes(admin.token));
  } finally { await configured.close(); }
});

test('cleanup previews only old simulator fixtures, refunds once and isolates other runs',async () => {
  const {customers:[customer],restaurants:[restaurant]}=await actors(0);
  const run=randomUUID();
  const setup=async(key:string)=>{
    const order=await http.create(customer,restaurant,key,{lat:near.lat+0.01,lng:near.lng+0.01});
    await http.payment(order);
    await http.status(restaurant,order.id,'ACCEPTED');
    await http.status(restaurant,order.id,'READY');
    return order.id;
  };
  const tagged=await setup(`tomato-sim:${run}:0`);
  const fresh=await setup(`tomato-sim:${run}:1`);
  const other=await setup(`tomato-sim:${randomUUID()}:0`);
  const legacy=await setup(randomUUID());
  const unrelated=await setup('ordinary-key');
  await db.query("UPDATE orders SET updated_at=now()-interval '2 hours' WHERE id=ANY($1::uuid[])",[[tagged,other,legacy,unrelated]]);
  await db.query("UPDATE dispatch_jobs SET misses=100 WHERE order_id=ANY($1::uuid[])",[[legacy,unrelated]]);
  await assert.rejects(cleanup(db,{apply:true}),/Select one/);
  await assert.rejects(cleanup(db,{run:'%',apply:true}),/UUID/);
  const preview=await cleanup(db,{run});
  assert.equal(preview.eligible,1);
  assert.equal(preview.cancelled,0);
  assert.equal((await http.order(customer,tagged)).status,'READY');
  const applied=await Promise.all([cleanup(db,{run,apply:true}),cleanup(db,{run,apply:true})]);
  assert.equal(applied[0].cancelled+applied[1].cancelled,1);
  assert.equal((await http.order(customer,tagged)).payment_status,'REFUNDED');
  assert.equal((await db.query('SELECT FROM dispatch_jobs WHERE order_id=$1',[tagged])).rowCount,0);
  assert.equal((await db.query('SELECT FROM mock_refunds WHERE order_id=$1',[tagged])).rowCount,1);
  assert.equal((await cleanup(db,{restaurant:restaurant.id,customer:customer.id,apply:true})).cancelled,1);
  assert.equal((await http.order(customer,legacy)).status,'CANCELLED');
  for (const id of [fresh,other,unrelated]) {
    assert.equal((await http.order(customer,id)).status,'READY');
    await http.status(restaurant,id,'CANCELLED');
  }
});

test('burst cleanup matches the tagged destination and rejects mismatched and malformed tags',async()=>{
  const plan=workload('burst',near,100,300,120);
  const {shop,delivery}=plan.orders[117];
  const {customers:[buyer],restaurants:[store]}=await http.actors({...plan.areas[shop],riders:0});
  const run=randomUUID();
  const orders=await Promise.all(['117','118','x'].map(index=>
    http.create(buyer,store,`tomato-sim-burst:${run}:${index}`,delivery)));
  await db.query("UPDATE orders SET updated_at=now()-interval '2 hours' WHERE id=ANY($1::uuid[])",[orders.map(o=>o.id)]);
  assert.equal((await cleanup(db,{run,apply:true})).cancelled,1);
  assert.equal((await http.order(buyer,orders[0].id)).status,'CANCELLED');
  for(const order of orders.slice(1)) {
    assert.equal((await http.order(buyer,order.id)).status,'PLACED');
    await http.status(buyer,order.id,'CANCELLED');
  }
});

test('remote shutdown settles known trips, refuses a different rider and is idempotent',async()=>{
  const center={lat:38,lng:79};
  const {customers:[customer],restaurants:[restaurant],riders:[rider,other]}=
    await http.actors({near:center,riders:2,customers:1,restaurants:1,rider_capacity:1});
  await http.ping(other,{...center,lat:38.02});
  const trip=await ready(customer,restaurant);
  await dispatchNext(trip.id);
  await http.accept(rider,await findOffer(rider,trip.id));
  await http.status(rider,trip.id,'PICKED_UP');
  const waiting=await http.create(customer,restaurant);
  await http.payment(waiting);
  const refused=await settleTrips(http,new Map([[trip.id,{customer,restaurant,rider:other}]]));
  assert.deepEqual(refused.unresolved,[trip.id]);
  assert.equal((await http.order(customer,trip.id)).status,'PICKED_UP');
  const pending=new Map([[trip.id,{customer,restaurant,rider}],[waiting.id,{customer,restaurant,rider}]]);
  assert.deepEqual(await settleTrips(http,pending),{finished:1,cancelled:1,alreadyClosed:0,unresolved:[]});
  assert.equal((await http.order(customer,trip.id)).status,'DELIVERED');
  assert.equal((await http.order(customer,waiting.id)).payment_status,'REFUNDED');
  assert.equal((await settleTrips(http,pending)).alreadyClosed,2);
});

test('pickup recovery requires the exact run, fixture, inactive rider and open incident, then finishes once',async()=>{
  const run=randomUUID();
  await assert.rejects(finishPickups(db,'%',true),/UUID/);
  const setup=async(lat:number,key:string,offset=0.01)=>{
    const center={lat,lng:79};
    const {customers:[buyer],restaurants:[shop],riders:[rider]}=
      await http.actors({near:center,riders:1,customers:1,restaurants:1,rider_capacity:1});
    const {id}=await http.create(buyer,shop,key,{lat:lat+offset,lng:79.01});
    await http.payment(await http.order(buyer,id));
    await http.status(shop,id,'ACCEPTED');
    await http.status(shop,id,'READY');
    await dispatchNext(id);
    await http.accept(rider,await findOffer(rider,id));
    await http.status(rider,id,'PICKED_UP');
    await db.query("UPDATE orders SET updated_at=now()-interval '2 hours' WHERE id=$1",[id]);
    await db.query("UPDATE rider_locations SET received_at=now()-interval '2 hours' WHERE rider_id=$1",[rider.id]);
    return {id,rider,buyer,center};
  };
  const correct=await setup(39,`tomato-sim:${run}:1`);
  const other=await setup(40,`tomato-sim:${randomUUID()}:2`);
  const mismatch=await setup(41,`tomato-sim:${run}:3`,0.013);
  const back=await setup(42,`tomato-sim:${run}:4`);
  assert.equal((await finishPickups(db,run,true)).finished,0);
  await recoverOffline(db);
  await http.ping(back.rider,back.center);
  assert.equal((await cleanup(db,{run,apply:true})).cancelled,0);
  assert.deepEqual((await finishPickups(db,run)).order_ids,[correct.id]);
  assert.equal((await http.order(correct.buyer,correct.id)).status,'PICKED_UP');
  const results=await Promise.all([finishPickups(db,run,true),finishPickups(db,run,true)]);
  assert.equal(results[0].finished+results[1].finished,1);
  assert.equal((await finishPickups(db,run)).eligible,0);
  assert.equal((await http.order(correct.buyer,correct.id)).status,'DELIVERED');
  assert.equal((await db.query("SELECT FROM order_events WHERE order_id=$1 AND status='DELIVERED'",[correct.id])).rowCount,1);
  assert.equal((await db.query('SELECT FROM rider_incidents WHERE order_id=$1 AND resolved_at IS NULL',[correct.id])).rowCount,0);
  assert.deepEqual((await route(correct.rider)).stops,[]);
  for (const trip of [other,mismatch,back]) {
    assert.equal((await http.order(trip.buyer,trip.id)).status,'PICKED_UP');
    await http.status(trip.rider,trip.id,'DELIVERED');
  }
});
