import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import type { Pool } from 'pg';
import { workload } from './workload.js';
import { remoteTransport } from './transport.js';
import { buildApi } from '../src/api.js';
import { openDb,migrate } from '../src/db.js';
import { runWorker } from '../src/dispatch.js';
import { client,HttpFailure,type ClientTransport,type Credentials,type OrderResult } from './client.js';
import { settleTrips,type PendingTrip } from './settle.js';

const { values } = parseArgs({ options:{
  scenario:{ type:'string',default:'standard' },
  orders:{ type:'string',default:'200' },riders:{ type:'string',default:'100' },
  seconds:{ type:'string',default:'90' },local:{ type:'boolean',default:false },
  lat:{ type:'string',default:'12.9716' },lng:{ type:'string',default:'77.5946' }
} });
const count = Number(values.orders);
const riders = Number(values.riders);
const seconds = Number(values.seconds);
assert.ok(Number.isInteger(count) && count > 0 && count <= 1000,'Invalid order count');
assert.ok(Number.isInteger(riders) && riders > 0 && riders <= 500,'Invalid rider count');
assert.ok(Number.isInteger(seconds) && seconds >= 30 && seconds <= 1800,'Invalid duration');
const secret = process.env.PAYMENT_WEBHOOK_SECRET ?? 'whsec_aiopen_r2_test';
const near = { lat:Number(values.lat),lng:Number(values.lng) };
const mode = values.scenario;
assert.ok(mode==='standard' || mode==='burst','Choose --scenario standard or burst');
const margin = mode==='burst' ? 0.03 : 0.02;
assert.ok(Number.isFinite(near.lat) && Math.abs(near.lat) <= 90-margin &&
  Number.isFinite(near.lng) && Math.abs(near.lng) <= 180-margin,'Invalid simulator pickup coordinates');
const plan = workload(mode,near,riders,count,seconds);
const locationInterval = 5000;
// Stagger the fleet at up to 80 polls/second. A rider handles at most one poll at a time.
const offerInterval = Math.max(1250,Math.ceil(riders*1000/80));
const travelMs = 11000;

function p95(samples:number[]) {
  if (!samples.length) return null;
  return Number([...samples].sort((a,b)=>a-b)[Math.ceil(samples.length*.95)-1].toFixed(1));
}

async function scenario(base:string, db?:Pool, transport?:ClientTransport) {
  const api = client(base,secret,transport);
  const groups = await Promise.all(plan.areas.map(area => api.actors(area)));
  const customers = groups.flatMap(group=>group.customers);
  const fleet = groups.flatMap((group,i)=>group.riders.map(rider=>({ rider,center:plan.areas[i].near })));
  const runId = randomUUID();
  console.error('Simulation run',runId);
  const unfinished = new Map<string,PendingTrip>();
  const unconfirmedCreates = new Set<number>();
  const clock = performance.now();
  const deadline = clock+seconds*1000;
  const stop = new AbortController();
  const interrupt = () => stop.abort(new Error('Simulation interrupted'));
  process.once('SIGINT',interrupt);
  process.once('SIGTERM',interrupt);
  const assignments = new Map<string,string>();
  const readyOrders:OrderResult[] = [];
  const streams:Promise<void>[] = [];
  const tracking = new Map<string,{ movement:boolean; etaChanged:boolean; terminal:boolean }>();
  const deliveries = new Map<string, Promise<void>>();
  const etaLag:number[] = [];
  const pingMs:number[] = [];
  const readyStarted = new Map<string,number>();
  const createToReadyMs:number[] = [];
  const readyToAcceptMs:number[] = [];
  const readyToPickupMs:number[] = [];
  const deliveryMs:number[] = [];
  let lastPickup = 0;
  let lastDelivery = 0;
  const timings = () => ({
    p95_create_to_ready_ms:p95(createToReadyMs),p95_ready_to_accept_ms:p95(readyToAcceptMs),
    p95_ready_to_pickup_ms:p95(readyToPickupMs),p95_delivery_request_ms:p95(deliveryMs),
    picked_up:readyToPickupMs.length,last_pickup_s:lastPickup,last_delivery_s:lastDelivery
  });
  let completed = 0;
  let expiredOffers = 0;

  function recordFailure(error:unknown): never {
    stop.abort(error);
    throw error;
  }
  async function pause(milliseconds:number) {
    try { await wait(milliseconds,undefined,{ signal:stop.signal }); }
    catch (error) { if (!stop.signal.aborted) throw error; }
  }
  async function subscribe(order:OrderResult,customer:Credentials) {
    const incoming = api.track(customer,order.id,stop.signal);
    const initial = await incoming.next();
    assert.equal(initial.value?.status,'PLACED','A new subscription must start with the current order');
    streams.push(watch(order,incoming).catch(error => {
      if (!stop.signal.aborted) stop.abort(error);
    }));
  }

  async function watch(order:OrderResult, incoming:ReturnType<typeof api.track>) {
    const state = { movement:false,etaChanged:false,terminal:false };
    tracking.set(order.id,state);
    const statuses = ['PLACED'];
    let lastLocation = '';
    let lastEta:number | null = null;
    for await (const event of incoming) {
      assert.equal(event.order_id,order.id);
      if (event.status !== statuses.at(-1)) statuses.push(event.status);
      if (event.location && typeof event.eta_seconds === 'number') {
        const point = `${event.location.lat},${event.location.lng}`;
        if (lastLocation && point !== lastLocation) {
          state.movement = true;
          etaLag.push(Date.now()-new Date(event.location.received_at).getTime());
        }
        if (lastEta !== null && lastEta !== event.eta_seconds) state.etaChanged = true;
        lastLocation = point;
        lastEta = event.eta_seconds;
      }
      if (event.status === 'DELIVERED') {
        assert.deepEqual(statuses,['PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED']);
        state.terminal = event.eta_seconds === 0;
      }
    }
  }

  const motion = Promise.all(fleet.map(async ({rider,center},index) => {
    await pause(locationInterval*index/fleet.length);
    let tick = 0;
    while (!stop.signal.aborted) {
      const started = performance.now();
      await api.ping(rider,{
        lat:center.lat + 0.004*Math.sin(index+tick*0.7),
        lng:center.lng + 0.004*Math.cos(index+tick*0.7)
      });
      tick++;
      const elapsed = performance.now()-started;
      pingMs.push(elapsed);
      await pause(Math.max(0,locationInterval-elapsed));
    }
  })).catch(recordFailure);

  const fulfillment = fleet.map(async ({rider},index) => {
    const inTransit = new Set<Promise<void>>();
    await pause(offerInterval*index/fleet.length);
    while (!stop.signal.aborted) {
      // The worker can offer an order before the restaurant receives its READY response.
      if (assignments.size === readyStarted.size) {
        await pause(offerInterval);
        continue;
      }
      if (inTransit.size) {
        await Promise.race(inTransit);
        continue;
      }
      const pollStarted = performance.now();
      const { offers } = await api.offers(rider);
      const ownOffers = offers.filter(offer => readyStarted.has(offer.order_id));
      // Finish accepting the batch before the first pickup closes pending offers.
      const accepted = await Promise.all(ownOffers.map(async offer => {
        const result = await api.accept(rider,offer).catch(error => {
          if (error instanceof HttpFailure && error.status === 409 && error.data.error?.code === 'OFFER_EXPIRED') {
            expiredOffers++;
            return;
          }
          throw error;
        });
        if (!result) return;
        assert.equal(result.order_id,offer.order_id);
        assert.equal(result.rider_id,rider.id);
        assert.ok(!assignments.has(offer.order_id),`Duplicate assignment for ${offer.order_id}`);
        assignments.set(offer.order_id,rider.id);
        const readyAt = readyStarted.get(offer.order_id)!;
        readyToAcceptMs.push(performance.now()-readyAt);
        return { offer,readyAt };
      }));
      const pickups = accepted.map(async reservation => {
        if (!reservation || stop.signal.aborted) return;
        const { offer,readyAt } = reservation;
        unfinished.get(offer.order_id)!.rider = rider;
        await api.status(rider,offer.order_id,'PICKED_UP');
        const pickedUp = performance.now();
        readyToPickupMs.push(pickedUp-readyAt);
        lastPickup = Number(((pickedUp-clock)/1000).toFixed(3));
        const delivery = pause(travelMs).then(async () => {
          if (stop.signal.aborted) return;
          const started = performance.now();
          await api.status(rider,offer.order_id,'DELIVERED');
          unfinished.delete(offer.order_id);
          const delivered = performance.now();
          deliveryMs.push(delivered-started);
          lastDelivery = Number(((delivered-clock)/1000).toFixed(3));
          if (delivered > deadline) return;
          completed++;
        }).catch(error => stop.abort(error)).finally(() => {
          deliveries.delete(offer.order_id);
          inTransit.delete(delivery);
        });
        inTransit.add(delivery);
        deliveries.set(offer.order_id,delivery);
      });
      // Wait for sibling pickups even if one fails, before inspecting states.
      await Promise.all(pickups.map(p=>p.catch(error=>stop.abort(error))));
      // Poll on a fixed cadence, including the network round trip. Never overlap a rider's polls.
      await pause(Math.max(0,offerInterval-(performance.now()-pollStarted)));
    }
  });
  const consumers = Promise.all(fulfillment).catch(recordFailure);
  const tag = mode==='burst' ? 'tomato-sim-burst' : 'tomato-sim';
  const producers = plan.orders.map(async ({ shop,customer:buyer,at,delivery },index) => {
    await pause(at);
    if (stop.signal.aborted) return;
    const started = performance.now();
    const restaurant = groups[shop].restaurants[0];
    const customer = customers[buyer];
    unconfirmedCreates.add(index);
    const order = await api.create(customer,restaurant,`${tag}:${runId}:${index}`,delivery);
    unconfirmedCreates.delete(index);
    unfinished.set(order.id,{customer,restaurant});
    if (stop.signal.aborted) return;
    // Payment changes payment_status only. Keep PLACED until both operations complete.
    await Promise.all([subscribe(order,customer),api.payment(order)]);
    await api.status(restaurant,order.id,'ACCEPTED');
    readyStarted.set(order.id,performance.now());
    await api.status(restaurant,order.id,'READY');
    createToReadyMs.push(performance.now()-started);
    readyOrders.push(order);
  });
  const producer = Promise.all(producers).catch(recordFailure);
  // Observe all independently started tasks immediately so a failure stops the run.
  void Promise.allSettled([producer,motion,consumers]);

  const progress = () => console.error(
    `After ${Math.round((performance.now()-clock)/1000)}s: ${readyOrders.length}/${count} ready, ${assignments.size} assigned, ${completed} delivered, ${expiredOffers} expired offers`
  );
  const timer = setInterval(progress,15000);
  try {
    while (completed < count && !stop.signal.aborted && performance.now() < deadline) await pause(150);
    if (stop.signal.aborted) throw stop.signal.reason;
    assert.equal(readyOrders.length,count,'Orders reached READY');
    assert.equal(completed,count,'Orders delivered before deadline');
    assert.equal(assignments.size,count,'Exactly one observed assignment per order');
    await Promise.race([Promise.all(streams),wait(3000,undefined,{ ref:false })]);
    if (stop.signal.aborted) throw stop.signal.reason;
    assert.equal(tracking.size,count);
    for (const [id,state] of tracking) {
      assert.ok(state.movement && state.etaChanged && state.terminal,
        `Incomplete SSE for ${id}: ${JSON.stringify(state)}`);
    }

    let audit = {};
    if (db) {
      const ids = readyOrders.map(order => order.id);
      const { rows:[totals] } = await db.query(
        `SELECT count(*)::integer AS delivered,
           count(DISTINCT o.restaurant_id)::integer AS restaurants,
           count(DISTINCT o.customer_id)::integer AS customers,
           count(DISTINCT o.delivery::geometry)::integer AS destinations,
           count(a.order_id)::integer AS assignments,
           (count(a.order_id) - count(DISTINCT a.order_id))::integer AS duplicate_assignments,
           count(p.order_id)::integer AS payments,
           round((percentile_cont(.95) WITHIN GROUP (ORDER BY extract(epoch FROM a.accepted_at-o.ready_at)*1000))::numeric,1)
             ::float AS p95_assignment_ms,
           round((percentile_cont(.95) WITHIN GROUP (ORDER BY extract(epoch FROM first_offer.at-o.ready_at)*1000))::numeric,1)
             ::float AS p95_first_offer_ms
         FROM orders o LEFT JOIN assignments a ON a.order_id=o.id
         LEFT JOIN payment_events p ON p.order_id=o.id
         CROSS JOIN LATERAL (SELECT min(created_at) AS at FROM offers WHERE order_id=o.id) first_offer
         WHERE o.id=ANY($1::uuid[]) AND o.status='DELIVERED'`,[ids]
      );
      for (const key of ['delivered','assignments','payments']) assert.equal(totals[key],count,key);
      assert.equal(totals.duplicate_assignments,0);
      assert.equal(totals.restaurants,Math.min(groups.length,count));
      assert.equal(totals.customers,Math.min(customers.length,count));
      assert.equal(totals.destinations,mode==='burst' ? count : 1);
      // The current assignment PK alone cannot detect overlaps across requeues.
      const { rows:[history] } = await db.query(
        `WITH reservations AS (
           SELECT created_at,ended_at,
             max(coalesce(ended_at,'infinity')) OVER
               (PARTITION BY order_id ORDER BY created_at,id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_end
           FROM offers WHERE order_id=ANY($1::uuid[])
         ) SELECT count(*) FILTER (WHERE prior_end>created_at)::int AS overlapping_offers,
                  count(*) FILTER (WHERE ended_at IS NULL)::int AS unclosed_offers FROM reservations`,[ids]);
      assert.equal(history.overlapping_offers,0);
      assert.equal(history.unclosed_offers,0);
      const { rows:[capacity] } = await db.query(
        `WITH e AS (
           SELECT rider_id,created_at AS at,1 AS delta FROM offers WHERE order_id=ANY($1::uuid[])
           UNION ALL
           SELECT rider_id,ended_at AS at,-1 AS delta FROM offers WHERE order_id=ANY($1::uuid[]) AND ended_at IS NOT NULL
         ), concurrent AS (
           SELECT rider_id,sum(delta) OVER (PARTITION BY rider_id ORDER BY at,delta ROWS UNBOUNDED PRECEDING) AS occupied FROM e
         ), provisioned AS (
           SELECT rider_id,count(*) AS capacity FROM rider_slots GROUP BY rider_id
         )
         SELECT COALESCE(max(occupied),0)::integer AS peak_slots,
                count(*) FILTER (WHERE occupied > capacity)::integer AS capacity_violations
         FROM concurrent JOIN provisioned USING (rider_id)`,[ids]
      );
      assert.equal(capacity.capacity_violations,0);
      assert.ok(capacity.peak_slots <= 2,'Rider capacity violated');
      const backlog = await db.query('SELECT 1 FROM dispatch_jobs WHERE order_id=ANY($1::uuid[])',[ids]);
      assert.equal(backlog.rowCount,0,'Dispatch backlog must drain');
      audit = { ...totals,...capacity,...history };
    }

    console.log(JSON.stringify({
      scenario:mode,orders:count,riders,seconds:Number(((performance.now()-clock)/1000).toFixed(2)),
      completed,assigned:assignments.size,...timings(),expired_offers:expiredOffers,tracking_samples:tracking.size,pings:pingMs.length,p95_ping_ms:p95(pingMs),
      p95_movement_sse_ms:p95(etaLag),database_audit:db ? audit : 'unavailable in remote mode'
    },null,2));
  } catch (error) {
    progress();
    console.error(timings());
    if (db) {
      console.error('API database pool', {total:db.totalCount,idle:db.idleCount,waiting:db.waitingCount});
      try {
        const {rows:[queue]}=await db.query(`SELECT count(*) AS jobs,
          count(*) FILTER (WHERE lease_until>now()) AS leased,
          count(*) FILTER (WHERE run_at<=now()) AS due,
          max(extract(epoch FROM now()-run_at)) FILTER (WHERE run_at<=now()) AS oldest_due_seconds
          FROM dispatch_jobs`);
        console.error('Dispatch queue',queue);
      } catch { console.error('Queue statistics unavailable'); }
    }
    throw error;
  } finally {
    clearInterval(timer);
    stop.abort();
    await Promise.allSettled([...producers,motion,consumers,...fulfillment]);
    await Promise.allSettled([...streams,...deliveries.values()]);
    process.off('SIGINT',interrupt);
    process.off('SIGTERM',interrupt);
    // Scoring has ended. Never add these deliveries to the result.
    if (!db && (unfinished.size || unconfirmedCreates.size)) {
      const report = await settleTrips(api,unfinished);
      console.error('Run cleanup', { runId,...report,unconfirmedCreates:[...unconfirmedCreates] });
    }
  }
}

if (values.local) {
  const url = process.env.TEST_DATABASE_URL;
  assert.ok(url,'Set TEST_DATABASE_URL to a disposable PostgreSQL/PostGIS instance');
  const schema = `tomato_sim_${randomUUID().replaceAll('-','')}`;
  const root = openDb(url);
  const options = { options:`-c search_path=${schema},public` };
  const db = openDb(url,options);
  // Mirror the deployed API and worker pools. HTTP bursts must not starve queue claims.
  const workerDb = openDb(url,options);
  const stop = new AbortController();
  let app:Awaited<ReturnType<typeof buildApi>> | undefined;
  let workers:Promise<void>[] = [];
  let schemaCreated = false;
  try {
    await root.query(`CREATE SCHEMA ${schema}`);
    schemaCreated = true;
    await migrate(db);
    app = await buildApi(db,{ jwtSecret:'local-simulator-only-32-character-secret',
      paymentSecret:secret,evalHooks:true,support:{ model:'unused',speed:7,roadFactor:1.25 } });
    const base = await app.listen({ port:0,host:'127.0.0.1' });
    workers = [1,2].map(() => runWorker(workerDb,{ radius:5000,signal:stop.signal }));
    await scenario(base,db);
  } finally {
    stop.abort();
    await Promise.all(workers);
    await app?.close();
    await Promise.all([db.end(),workerDb.end()]);
    try { if (schemaCreated) await root.query(`DROP SCHEMA ${schema} CASCADE`); }
    finally { await root.end(); }
  }
} else {
  const base = process.env.TOMATO_BASE_URL ?? 'http://127.0.0.1:3000';
  const transport = await remoteTransport(base);
  try { await scenario(base,undefined,transport); }
  finally { transport.close(); }
}
