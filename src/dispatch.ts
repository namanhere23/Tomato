import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import type { Pool } from 'pg';
import { transaction } from './db.js';
import { busy, conflict, missing } from './http.js';
import { lockOrder } from './orders.js';
import { chooseRider, lockRiderRoute, withdrawPendingOffers } from './routing.js';
import { recoverOffline } from './recovery.js';

type Job = { order_id: string; lease_token: string; tried_riders: string[]; misses: number };

type InboxOffer = { order_id:string; offer_id:string };
type Waiter = { rider:string; resolve:(value:{ offers:InboxOffer[] })=>void; reject:(error:unknown)=>void };

// A burst of offer polls shares one query. The next window waits for the prior
// query to finish so slow reads can't take every connection away from writes.
export function offerInbox(db:Pool) {
  let waiting:Waiter[] = [];
  let running = false;
  async function flush() {
    const batch = waiting;
    waiting = [];
    try {
      const ids = [...new Set(batch.map(w=>w.rider))];
      const { rows } = await db.query<InboxOffer & { rider_id:string }>({
        name:'tomato-offer-inbox-v1',
        text:`SELECT rider_id,id AS offer_id,order_id FROM offers
          WHERE rider_id=ANY($1::uuid[]) AND state='PENDING' AND expires_at>clock_timestamp()
          ORDER BY expires_at,id`,
        values:[ids]
      });
      const byRider = new Map<string,InboxOffer[]>();
      for (const {rider_id,order_id,offer_id} of rows) {
        if (!byRider.has(rider_id)) byRider.set(rider_id,[]);
        byRider.get(rider_id)!.push({order_id,offer_id});
      }
      for (const w of batch) w.resolve({offers:byRider.get(w.rider) ?? []});
    } catch (error) {
      for (const w of batch) w.reject(error);
    } finally {
      if (waiting.length) setTimeout(flush,0);
      else running = false;
    }
  }
  return (rider:string) => new Promise<{ offers:InboxOffer[] }>((resolve,reject) => {
    if (waiting.length>=512) return reject(busy());
    waiting.push({rider,resolve,reject});
    if (!running) {
      running = true;
      setTimeout(flush,35);
    }
  });
}

export async function acceptOffer(db: Pool, rider: string, offerId: string) {
  const result = await transaction(db, async client => {
    const { rows: [offer] } = await client.query(
      'SELECT order_id FROM offers WHERE id=$1 AND rider_id=$2', [offerId,rider]
    );
    if (!offer) throw missing();
    const order = await lockOrder(client,offer.order_id);
    await lockRiderRoute(client,rider);
    await client.query('SELECT 1 FROM dispatch_jobs WHERE order_id=$1 FOR UPDATE', [order.id]);
    const response = { order_id: order.id, offer_id: offerId, rider_id: rider };
    const { rows: [current] } = await client.query(
      `SELECT state,expires_at <= clock_timestamp() AS expired,
         EXISTS (SELECT FROM assignments WHERE offer_id=$1) AS assigned,
         EXISTS (SELECT FROM offers f JOIN orders o ON o.id=f.order_id
                 WHERE f.rider_id=$2 AND f.state='ACCEPTED'
                   AND (o.status<>'READY' OR o.restaurant_id<>$3)) AS incompatible
       FROM offers WHERE id=$1`, [offerId,rider,order.restaurant_id]
    );
    // The assignment row survives cancellation and delivery for history. Only
    // the live offer can acknowledge a retry, even after its original deadline.
    if (current.assigned && current.state === 'ACCEPTED' && (order.status === 'READY' || order.status === 'PICKED_UP')) {
      return response;
    }
    if (current.state === 'EXPIRED' || (current.state === 'PENDING' && current.expired)) {
      throw conflict('OFFER_EXPIRED','This offer has expired');
    }
    if (order.status !== 'READY' || current.state !== 'PENDING') {
      throw conflict('OFFER_UNAVAILABLE','This offer is no longer available');
    }
    if (current.incompatible) {
      // Also retire pending offers left by a pickup on an older API instance.
      await withdrawPendingOffers(client,rider);
      return null;
    }
    const online = await client.query(
      "SELECT 1 FROM rider_locations WHERE rider_id=$1 AND received_at > clock_timestamp()-interval '60 seconds'", [rider]
    );
    if (!online.rowCount) throw conflict('RIDER_OFFLINE','Send a fresh location ping before accepting');

    const claimed = await client.query(
      "UPDATE offers SET state='ACCEPTED' WHERE id=$1 AND state='PENDING' AND expires_at > clock_timestamp()", [offerId]
    );
    if (!claimed.rowCount) throw conflict('OFFER_EXPIRED','This offer has expired');
    await client.query('INSERT INTO assignments(order_id,offer_id,rider_id) VALUES ($1,$2,$3)', [order.id,offerId,rider]);
    await client.query('DELETE FROM dispatch_jobs WHERE order_id=$1', [order.id]);
    return response;
  });
  // Commit the withdrawal and immediate retry before returning the conflict.
  if (!result) throw conflict('OFFER_UNAVAILABLE','This offer is no longer available');
  return result;
}

export async function claimJobs(db: Pool, batch: number, radius = 5000) {
  // New jobs and pending offer deadlines always have misses=0. For retries, probe
  // supply once per pickup instead of leasing and rewriting every stranded order.
  // This is only a prefilter. processJob still checks the route and locks the slot.
  const { rows } = await db.query<Job>({
    name:'tomato-claim-with-supply-v1',
    text:`WITH retry_origins AS MATERIALIZED (
       SELECT DISTINCT o.restaurant_id
       FROM dispatch_jobs j JOIN orders o ON o.id=j.order_id
       WHERE j.misses>0 AND j.run_at<=statement_timestamp()
         AND (j.lease_until IS NULL OR j.lease_until<=statement_timestamp())
     ), serviceable AS MATERIALIZED (
       SELECT r.id FROM retry_origins w JOIN actors r ON r.id=w.restaurant_id
       WHERE EXISTS (
         SELECT 1 FROM rider_locations l
         LEFT JOIN offers f ON f.rider_id=l.rider_id AND f.state IN ('PENDING','ACCEPTED')
         WHERE l.received_at>statement_timestamp()-interval '60 seconds'
           AND ST_DWithin(l.point,r.pickup,$2,false)
           AND (f.id IS NULL OR (
             EXISTS (SELECT 1 FROM orders p WHERE p.id=f.order_id
                     AND p.restaurant_id=r.id AND p.status='READY')
             AND EXISTS (SELECT 1 FROM rider_slots s WHERE s.rider_id=l.rider_id AND s.slot=2)
             AND NOT EXISTS (SELECT 1 FROM offers other WHERE other.rider_id=l.rider_id
                             AND other.state IN ('PENDING','ACCEPTED') AND other.id<>f.id)
           ))
       )
     ), due AS (
       SELECT j.order_id FROM dispatch_jobs j JOIN orders o ON o.id=j.order_id
       WHERE j.run_at <= statement_timestamp() AND (j.lease_until IS NULL OR j.lease_until <= statement_timestamp())
         AND (j.misses=0 OR o.restaurant_id IN (SELECT id FROM serviceable))
       ORDER BY j.run_at,j.order_id LIMIT $1 FOR UPDATE OF j SKIP LOCKED
     )
     UPDATE dispatch_jobs j SET lease_token=gen_random_uuid(),lease_until=clock_timestamp()+interval '10 seconds'
     FROM due WHERE j.order_id=due.order_id RETURNING j.*`,
    values:[batch,radius]
  });
  return rows;
}

export async function processJob(db: Pool, claim: Job, radius: number) {
  return transaction(db, async client => {
    const order = await lockOrder(client,claim.order_id);
    const { rows: [job] } = await client.query<Job>(
      `SELECT * FROM dispatch_jobs WHERE order_id=$1 AND lease_token=$2
       AND lease_until > clock_timestamp() FOR UPDATE`, [order.id,claim.lease_token]
    );
    if (!job) return;
    if (order.status !== 'READY') {
      await client.query('DELETE FROM dispatch_jobs WHERE order_id=$1', [order.id]);
      return;
    }
    const { rows: [pending] } = await client.query(
      "SELECT id,expires_at,expires_at <= clock_timestamp() AS expired FROM offers WHERE order_id=$1 AND state='PENDING'",
      [order.id]
    );
    if (pending) {
      if (pending.expired) await client.query("UPDATE offers SET state='EXPIRED',ended_at=clock_timestamp() WHERE id=$1", [pending.id]);
      await client.query(
        `UPDATE dispatch_jobs SET run_at=COALESCE($2,clock_timestamp()),lease_token=NULL,lease_until=NULL WHERE order_id=$1`,
        [order.id,pending.expired ? null : pending.expires_at]
      );
      return;
    }

    const candidate = await chooseRider(client,order.id,order.restaurant_id,radius,job.tried_riders);
    if (candidate) {
      // READ COMMITTED takes a fresh snapshot after acquiring the rider guard.
      // A concurrent reservation, cancellation or expiry invalidates the old pairing.
      const inserted = await client.query<{ expires_at: Date }>(
        `INSERT INTO offers(id,order_id,rider_id,slot,state,created_at,expires_at)
         SELECT $1,$2,$3,$4,'PENDING',t.now,t.now+interval '30 seconds'
         FROM rider_locations l CROSS JOIN (SELECT clock_timestamp() AS now) t
         WHERE l.rider_id=$3 AND l.received_at > t.now-interval '60 seconds'
         AND ST_DWithin(l.point,(SELECT pickup FROM actors WHERE id=$5),$6,false)
         AND ARRAY(SELECT f.id FROM offers f WHERE f.rider_id=$3 AND f.state IN ('PENDING','ACCEPTED'))
             = array_remove(ARRAY[$7::uuid],NULL)
         AND ($7::uuid IS NULL OR EXISTS (
           SELECT 1 FROM offers f JOIN orders o ON o.id=f.order_id
           WHERE f.id=$7 AND o.status='READY' AND (f.state='ACCEPTED' OR f.expires_at>t.now)))
         ON CONFLICT DO NOTHING RETURNING expires_at`,
        [randomUUID(),order.id,candidate.rider_id,candidate.slot,order.restaurant_id,radius,candidate.companion]
      );
      if (inserted.rowCount) {
        await client.query(
          `UPDATE dispatch_jobs SET run_at=$2,tried_riders=array_append(tried_riders,$3),misses=0,
           lease_token=NULL,lease_until=NULL WHERE order_id=$1`, [order.id,inserted.rows[0].expires_at,candidate.rider_id]
        );
        return;
      }
    }

    const delay = candidate ? 80 : Math.min(2000, 250 * 2 ** Math.min(job.misses,3) + Math.floor(Math.random()*100));
    await client.query(
      `UPDATE dispatch_jobs SET run_at=clock_timestamp()+$2::integer*interval '1 millisecond',
       misses=misses+1,tried_riders=CASE WHEN $3 THEN tried_riders ELSE '{}'::uuid[] END,
       lease_token=NULL,lease_until=NULL WHERE order_id=$1`, [order.id,delay,Boolean(candidate)]
    );
  });
}

export async function runWorker(db: Pool, opts: { radius: number; signal: AbortSignal; interval?: number; graceSeconds?:number }) {
  const pause = async () => {
    try { await wait(opts.interval ?? 250, undefined, { signal: opts.signal }); }
    catch (error) { if (!opts.signal.aborted) throw error; }
  };
  let nextSweep = 0;
  while (!opts.signal.aborted) {
    if (performance.now() >= nextSweep) {
      try { await recoverOffline(db,opts.graceSeconds); }
      catch (error) { console.error('Offline rider sweep failed',error); }
      nextSweep = performance.now()+5000;
    }
    try {
      const jobs = await claimJobs(db,8,opts.radius);
      if (!jobs.length) { await pause(); continue; }
      await Promise.all(jobs.map(async job => {
        try { await processJob(db,job,opts.radius); }
        catch (error) { console.error('Dispatch job failed; lease will expire', job.order_id, error); }
      }));
    } catch (error) {
      console.error('Dispatch claim failed',error);
      await pause();
    }
  }
}
