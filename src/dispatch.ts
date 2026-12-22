import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import type { Pool } from 'pg';
import { transaction } from './db.js';
import { conflict, missing } from './http.js';
import { lockOrder } from './orders.js';
import type { Point } from './actors.js';

type Job = { order_id: string; lease_token: string; tried_riders: string[]; misses: number };
type Slot = { rider_id: string; slot: number };

export async function ping(db: Pool, rider: string, point: Point, receivedAt: Date) {
  await db.query(
    `INSERT INTO rider_locations(rider_id,point,received_at)
     VALUES ($1,ST_SetSRID(ST_MakePoint($2,$3),4326)::geography,$4)
     ON CONFLICT(rider_id) DO UPDATE SET point=excluded.point, received_at=excluded.received_at
     WHERE excluded.received_at >= rider_locations.received_at`,
    [rider,point.lng,point.lat,receivedAt]
  );
}

export async function listOffers(db: Pool, rider: string) {
  const result = await db.query(
    `SELECT id AS offer_id,order_id FROM offers
     WHERE rider_id=$1 AND state='PENDING' AND expires_at > clock_timestamp()
     ORDER BY expires_at,id`, [rider]
  );
  return { offers: result.rows };
}

export async function acceptOffer(db: Pool, rider: string, offerId: string) {
  return transaction(db, async client => {
    const { rows: [offer] } = await client.query(
      'SELECT order_id,slot FROM offers WHERE id=$1 AND rider_id=$2', [offerId,rider]
    );
    if (!offer) throw missing();
    const order = await lockOrder(client,offer.order_id);
    await client.query('SELECT 1 FROM dispatch_jobs WHERE order_id=$1 FOR UPDATE', [order.id]);
    const accepted = await client.query(
      'SELECT 1 FROM assignments WHERE order_id=$1 AND offer_id=$2', [order.id,offerId]
    );
    const response = { order_id: order.id, offer_id: offerId, rider_id: rider };
    if (accepted.rowCount) return response;

    await client.query('SELECT 1 FROM rider_slots WHERE rider_id=$1 AND slot=$2 FOR UPDATE', [rider,offer.slot]);
    const { rows: [current] } = await client.query(
      'SELECT state,expires_at <= clock_timestamp() AS expired FROM offers WHERE id=$1', [offerId]
    );
    if (current.state === 'EXPIRED' || (current.state === 'PENDING' && current.expired)) {
      throw conflict('OFFER_EXPIRED','This offer has expired');
    }
    if (order.status !== 'READY' || current.state !== 'PENDING') {
      throw conflict('OFFER_UNAVAILABLE','This offer is no longer available');
    }
    const online = await client.query(
      "SELECT 1 FROM rider_locations WHERE rider_id=$1 AND received_at > clock_timestamp()-interval '60 seconds'", [rider]
    );
    if (!online.rowCount) throw conflict('RIDER_OFFLINE','Send a fresh location ping before accepting');

    const claimed = await client.query(
      "UPDATE offers SET state='ACCEPTED' WHERE id=$1 AND expires_at > clock_timestamp()", [offerId]
    );
    if (!claimed.rowCount) throw conflict('OFFER_EXPIRED','This offer has expired');
    await client.query('INSERT INTO assignments(order_id,offer_id,rider_id) VALUES ($1,$2,$3)', [order.id,offerId,rider]);
    await client.query('DELETE FROM dispatch_jobs WHERE order_id=$1', [order.id]);
    return response;
  });
}

export async function claimJobs(db: Pool, batch: number) {
  const { rows } = await db.query<Job>(
    `WITH due AS (
       SELECT order_id FROM dispatch_jobs
       WHERE run_at <= statement_timestamp() AND (lease_until IS NULL OR lease_until <= statement_timestamp())
       ORDER BY run_at,order_id LIMIT $1 FOR UPDATE SKIP LOCKED
     )
     UPDATE dispatch_jobs j SET lease_token=gen_random_uuid(),lease_until=clock_timestamp()+interval '10 seconds'
     FROM due WHERE j.order_id=due.order_id RETURNING j.*`, [batch]
  );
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

    const { rows: [candidate] } = await client.query<Slot>(
      `SELECT s.rider_id,s.slot FROM rider_locations l JOIN rider_slots s ON s.rider_id=l.rider_id
       WHERE l.received_at > statement_timestamp()-interval '60 seconds'
         AND ST_DWithin(l.point,(SELECT pickup FROM actors WHERE id=$1),$2,false)
         AND NOT (s.rider_id=ANY($3::uuid[]))
         AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.rider_id=s.rider_id AND f.slot=s.slot
                         AND f.state IN ('PENDING','ACCEPTED'))
       ORDER BY l.point <-> (SELECT pickup FROM actors WHERE id=$1), s.rider_id,s.slot
       LIMIT 1 FOR UPDATE OF s SKIP LOCKED`, [order.restaurant_id,radius,job.tried_riders]
    );
    if (candidate) {
      const inserted = await client.query<{ expires_at: Date }>(
        `INSERT INTO offers(id,order_id,rider_id,slot,state,created_at,expires_at)
         SELECT $1,$2,$3,$4,'PENDING',t.now,t.now+interval '30 seconds'
         FROM rider_locations l CROSS JOIN (SELECT clock_timestamp() AS now) t
         WHERE l.rider_id=$3 AND l.received_at > t.now-interval '60 seconds'
         AND ST_DWithin(l.point,(SELECT pickup FROM actors WHERE id=$5),$6,false)
         ON CONFLICT DO NOTHING RETURNING expires_at`,
        [randomUUID(),order.id,candidate.rider_id,candidate.slot,order.restaurant_id,radius]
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

export async function runWorker(db: Pool, opts: { radius: number; signal: AbortSignal; interval?: number }) {
  const pause = async () => {
    try { await wait(opts.interval ?? 250, undefined, { signal: opts.signal }); }
    catch (error) { if (!opts.signal.aborted) throw error; }
  };
  while (!opts.signal.aborted) {
    try {
      const jobs = await claimJobs(db,8);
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
