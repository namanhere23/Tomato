import type { Pool, PoolClient } from 'pg';

// Use the same guard as chooseRider, including for an offer in slot 2.
// Acceptance and pickup take this lock before touching any pending jobs.
export async function lockRiderRoute(client:PoolClient, rider:string) {
  await client.query('SELECT 1 FROM rider_slots WHERE rider_id=$1 AND slot=1 FOR UPDATE',[rider]);
}

// Call after locking the route, in a separate statement so we see reservations
// committed while waiting. Lock the job before the offer, as expiry and cancellation
// do. Leave accepted stops alone and keep tried_riders for the next dispatch.
export async function withdrawPendingOffers(client:PoolClient, rider:string) {
  await client.query(`
    WITH pending AS MATERIALIZED (
      SELECT f.id FROM offers f JOIN dispatch_jobs j ON j.order_id=f.order_id
      WHERE f.rider_id=$1 AND f.state='PENDING' FOR UPDATE OF j
    ), withdrawn AS (
      UPDATE offers f SET ended_at=clock_timestamp(),
        state=CASE WHEN f.expires_at<=clock_timestamp() THEN 'EXPIRED' ELSE 'CANCELLED' END
      FROM pending p WHERE f.id=p.id AND f.state='PENDING'
      RETURNING f.order_id
    )
    UPDATE dispatch_jobs j SET run_at=clock_timestamp(),lease_token=NULL,lease_until=NULL,misses=0
    FROM withdrawn w WHERE j.order_id=w.order_id`,[rider]);
}

// Both callers use the same pickup area and thresholds. A busy rider may have
// two rows in nearby. Only riders with no live offer contribute to idle supply.
// Materialize policy so a nested loop cannot recount every job for each rider.
const areaPolicy = `
  WITH origin AS (SELECT pickup FROM actors WHERE id=$1),
  nearby AS MATERIALIZED (
    SELECT l.rider_id,l.point <-> r.pickup AS meters,
           f.id AS companion,f.order_id,f.slot,f.state,f.expires_at
    FROM origin r JOIN rider_locations l ON ST_DWithin(l.point,r.pickup,$2,false)
    LEFT JOIN offers f ON f.rider_id=l.rider_id AND f.state IN ('PENDING','ACCEPTED')
    WHERE l.received_at>statement_timestamp()-interval '60 seconds'
      AND EXISTS (SELECT 1 FROM rider_slots s WHERE s.rider_id=l.rider_id AND s.slot=1)
  ), pressure AS (
    SELECT count(*)::int AS waiting_orders,
           (SELECT count(*)::int FROM nearby WHERE companion IS NULL) AS idle_riders
    FROM dispatch_jobs j JOIN orders o ON o.id=j.order_id JOIN actors r ON r.id=o.restaurant_id
    WHERE o.status='READY' AND ST_DWithin(r.pickup,(SELECT pickup FROM origin),$2,false)
      AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=j.order_id
        AND f.state='PENDING' AND f.expires_at>statement_timestamp())
  ), policy AS MATERIALIZED (
    SELECT load.*,CASE WHEN surge THEN 500 ELSE 250 END AS max_detour_m,
           CASE WHEN surge THEN 0.20 ELSE 0.10 END::float8 AS max_detour_ratio
    FROM (SELECT *,waiting_orders>=2 AND waiting_orders>idle_riders AS surge FROM pressure) load
  )`;

export async function dispatchPressure(db:Pool, restaurant:string, radius:number) {
  const { rows:[policy] } = await db.query(`${areaPolicy} SELECT * FROM policy`,[restaurant,radius]);
  return { ...policy,radius_m:radius };
}

type Candidate = { rider_id:string; slot:number; companion:string | null };

export async function chooseRider(client: PoolClient, orderId:string, restaurant:string, radius:number, tried:string[]) {
  // Read supply and candidate locations once in the same statement snapshot.
  // Slot 1 serializes all reservations for this rider without blocking GPS writes.
  const { rows:[candidate] } = await client.query<Candidate>({
    name:'tomato-rider-selection-v1',
    text:`${areaPolicy}, target AS MATERIALIZED (
       SELECT o.delivery,r.pickup,ST_Distance(r.pickup,o.delivery,false) AS direct
       FROM orders o CROSS JOIN origin r WHERE o.id=$4
     )
     SELECT n.rider_id,CASE WHEN n.slot=1 THEN 2 ELSE 1 END AS slot,n.companion
     FROM nearby n
     JOIN rider_slots guard ON guard.rider_id=n.rider_id AND guard.slot=1
     LEFT JOIN orders other ON other.id=n.order_id
     CROSS JOIN target t CROSS JOIN policy p
     CROSS JOIN LATERAL (SELECT ST_Distance(t.pickup,other.delivery,false) AS other_direct) d
     WHERE NOT (n.rider_id=ANY($3::uuid[]))
       AND (n.companion IS NULL OR (
         other.restaurant_id=$1 AND other.status='READY'
         AND (n.state='ACCEPTED' OR n.expires_at>statement_timestamp())
         AND EXISTS (SELECT 1 FROM rider_slots s WHERE s.rider_id=n.rider_id AND s.slot=2)
         AND NOT EXISTS (SELECT 1 FROM offers busy WHERE busy.rider_id=n.rider_id
           AND busy.id<>n.companion AND busy.state IN ('PENDING','ACCEPTED'))
         -- The inter-stop leg is the same in either direction. Visit the nearer drop first.
         AND LEAST(t.direct,d.other_direct)+ST_Distance(other.delivery,t.delivery,false)
             <= GREATEST(t.direct,d.other_direct)+LEAST(p.max_detour_m,p.max_detour_ratio*GREATEST(t.direct,d.other_direct))
       ))
     ORDER BY n.meters,n.companion IS NULL,n.rider_id
     LIMIT 1 FOR UPDATE OF guard SKIP LOCKED`,
    values:[restaurant,radius,tried,orderId]
  });
  return candidate;
}

// An accepted pair shares a pickup. Removing a completed/cancelled offer immediately shortens the route.
export async function riderRoute(db:Pool, rider:string) {
  const { rows } = await db.query<{
    order_id:string; restaurant_id:string; status:string; pickup_lat:number; pickup_lng:number;
    lat:number; lng:number;
  }>(
    `SELECT o.id AS order_id,o.restaurant_id,o.status,
       ST_Y(r.pickup::geometry) AS pickup_lat,ST_X(r.pickup::geometry) AS pickup_lng,
       ST_Y(o.delivery::geometry) AS lat,ST_X(o.delivery::geometry) AS lng
     FROM offers f JOIN orders o ON o.id=f.order_id JOIN actors r ON r.id=o.restaurant_id
     WHERE f.rider_id=$1 AND f.state='ACCEPTED'
     ORDER BY ST_Distance(r.pickup,o.delivery,false),o.id`, [rider]
  );
  const pickups = rows.filter(o => o.status==='READY');
  const stops = [
    ...Array.from(new Set(pickups.map(o => o.restaurant_id)),restaurant_id => {
      const group = pickups.filter(o => o.restaurant_id===restaurant_id);
      return { type:'pickup',restaurant_id,order_ids:group.map(o=>o.order_id),
        lat:group[0].pickup_lat,lng:group[0].pickup_lng };
    }),
    ...rows.map(({ order_id,lat,lng }) => ({ type:'dropoff',order_id,lat,lng }))
  ];
  return { batched:rows.length===2 && rows[0].restaurant_id===rows[1].restaurant_id, stops };
}
