import type { Pool } from 'pg';
import { predictions } from './delay.js';
import { dispatchPressure } from './routing.js';
import { readTracking } from './tracking.js';
import type { ApiConfig } from './api.js';

// Evaluate heartbeats against the database clock for both the dashboard and probe.
const workerAge = '(SELECT extract(epoch FROM statement_timestamp()-last_sweep)::float8 FROM dispatch_health)';
const freshHeartbeat = (seconds:number|null) => seconds!=null && seconds>=0 && seconds<20;

export async function workerReady(db:Pool) {
  const {rows:[row]} = await db.query(`SELECT ${workerAge} AS age`);
  return freshHeartbeat(row.age);
}

export async function totals(db:Pool) {
  const { rows:[stats] } = await db.query(`
    WITH fleet AS (
      SELECT l.rider_id,count(f.id) AS load,count(f.id) FILTER (WHERE f.state='ACCEPTED') AS assigned
      FROM rider_locations l LEFT JOIN offers f ON f.rider_id=l.rider_id AND f.state IN ('PENDING','ACCEPTED')
      WHERE l.received_at>statement_timestamp()-interval '60 seconds' GROUP BY l.rider_id
    ), dispatch AS (
      SELECT extract(epoch FROM a.accepted_at-o.ready_at)::float8 AS seconds
      FROM orders o LEFT JOIN assignments a ON a.order_id=o.id
      WHERE o.ready_at>=statement_timestamp()-interval '24 hours' AND o.status<>'CANCELLED'
    ), recent AS (
      SELECT state FROM offers WHERE created_at>=statement_timestamp()-interval '24 hours'
    )
    SELECT (SELECT count(*)::int FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED')) AS active_orders,
      (SELECT count(*)::int FROM orders WHERE status='DELIVERED'
        AND updated_at>=statement_timestamp()-interval '24 hours') AS delivered_24h,
      (SELECT count(*)::int FROM dispatch_jobs) AS queue_depth,
      (SELECT count(*)::int FROM fleet) AS online_riders,
      (SELECT count(*)::int FROM fleet WHERE load=0) AS available_riders,
      (SELECT count(*)::int FROM fleet WHERE assigned>=2) AS batched_riders,
      (SELECT avg((load>0)::int)::float8 FROM fleet) AS rider_utilization_ratio,
      (SELECT avg(seconds) FROM dispatch) AS assignment_mean_seconds,
      (SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds) FROM dispatch) AS assignment_p95_seconds,
      (SELECT avg((seconds IS NOT NULL)::int)::float8 FROM dispatch) AS dispatch_success_ratio,
      (SELECT avg((state='EXPIRED')::int)::float8 FROM recent WHERE state<>'PENDING') AS offer_expiration_ratio,
      (SELECT count(*)::int FROM rider_incidents WHERE resolved_at IS NULL) AS escalations,
      (SELECT count(*)::int FROM rider_incidents WHERE kind='REQUEUED'
        AND created_at>=statement_timestamp()-interval '24 hours') AS requeued_24h,
      (SELECT coalesce(sum(occurrences),0)::float8 FROM gps_flags) AS gps_anomalies,
      ${workerAge} AS worker_age_seconds`);
  return { ...stats,worker_up:Number(freshHeartbeat(stats.worker_age_seconds)) };
}

export async function operations(db:Pool,config:ApiConfig) {
  const stats = await totals(db);
  const { rows:riders } = await db.query(`
    SELECT l.rider_id,ST_Y(l.point::geometry) AS lat,ST_X(l.point::geometry) AS lng,l.received_at,
      count(f.id)::int AS load,count(f.id) FILTER (WHERE f.state='ACCEPTED')::int AS assigned
    FROM rider_locations l LEFT JOIN offers f ON f.rider_id=l.rider_id AND f.state IN ('PENDING','ACCEPTED')
    WHERE l.received_at>statement_timestamp()-interval '60 seconds'
    GROUP BY l.rider_id ORDER BY l.received_at DESC LIMIT 500`);
  const { rows:active } = await db.query(`
    SELECT id FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED')
    ORDER BY updated_at,id LIMIT 100`);
  const tracking = active.length ? await readTracking(db,active.map(row=>row.id)) : [];
  const risks = await predictions(db,tracking,config.support);
  const { rows:origins } = await db.query(`
    SELECT r.id,ST_Y(r.pickup::geometry) AS lat,ST_X(r.pickup::geometry) AS lng
    FROM dispatch_jobs j JOIN orders o ON o.id=j.order_id JOIN actors r ON r.id=o.restaurant_id
    GROUP BY r.id ORDER BY count(*) DESC,r.id LIMIT 8`);
  const areas = [];
  for (const origin of origins) {
    areas.push({ ...origin,...await dispatchPressure(db,origin.id,config.dispatchRadius ?? 5000) });
  }
  const { rows:flags } = await db.query(`
    SELECT rider_id,kind,occurrences::float8,last_seen,distance_m,speed_mps FROM gps_flags
    WHERE last_seen>statement_timestamp()-interval '24 hours' ORDER BY last_seen DESC LIMIT 30`);
  const { rows:incidents } = await db.query(`
    SELECT order_id,rider_id,kind,created_at,resolved_at FROM rider_incidents
    WHERE resolved_at IS NULL OR created_at>statement_timestamp()-interval '24 hours'
    ORDER BY (resolved_at IS NULL) DESC,created_at DESC LIMIT 50`);
  return { as_of:new Date(),stats,riders,areas,flags,incidents,risks };
}
