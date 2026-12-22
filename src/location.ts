import type { Pool } from 'pg';
import type { Point } from './actors.js';

export type Ping = Point & { observed_at?:string };
type Flag = 'INVALID_COORDINATES'|'STALE_PING'|'CLOCK_SKEW'|'POSITION_JUMP'|'EXCESS_SPEED';

export async function flagGps(db:Pool,rider:string,kind:Flag) {
  await db.query(`INSERT INTO gps_flags(rider_id,kind) VALUES ($1,$2)
    ON CONFLICT(rider_id,kind) DO UPDATE SET occurrences=gps_flags.occurrences+1,last_seen=clock_timestamp()`,[rider,kind]);
}

export async function ping(db:Pool,rider:string,point:Ping,receivedAt:Date) {
  const observed = point.observed_at ? new Date(point.observed_at) : receivedAt;
  const age = receivedAt.getTime()-observed.getTime();
  if (age>=60000 || age < -30000) {
    const flag = age>=60000 ? 'STALE_PING' : 'CLOCK_SKEW';
    await flagGps(db,rider,flag);
    return { ok:true,stored:false,flag };
  }
  // Compare with the most recent locked sample. Never let a device clock extend availability.
  const { rows:[result] } = await db.query<{ stored:boolean; flag:Flag|null }>({
    name:'tomato-location-v3',
    text:`WITH previous AS MATERIALIZED (
      SELECT point,received_at,observed_at FROM rider_locations WHERE rider_id=$1 FOR UPDATE
    ), written AS (
      INSERT INTO rider_locations(rider_id,point,received_at,observed_at)
      SELECT $1,ST_SetSRID(ST_MakePoint($2,$3),4326)::geography,$4::timestamptz,$5::timestamptz
      FROM (SELECT count(*) FROM previous) locked
      ON CONFLICT (rider_id) DO UPDATE SET point=excluded.point,received_at=excluded.received_at,
        observed_at=excluded.observed_at
      WHERE excluded.received_at>=rider_locations.received_at AND
        (rider_locations.observed_at IS NULL OR excluded.observed_at>rider_locations.observed_at)
      RETURNING point
    ), movement AS (
      SELECT w.point IS NOT NULL AS stored, CASE WHEN p.observed_at IS NOT NULL THEN w.point <-> p.point END AS meters,
        extract(epoch FROM $4::timestamptz-p.received_at) AS seconds
      FROM (VALUES(1)) seed(x) LEFT JOIN previous p ON true LEFT JOIN written w ON true
    ), classified AS (
      SELECT *,CASE WHEN NOT stored THEN 'STALE_PING'
        WHEN seconds<=60 AND meters>5000 THEN 'POSITION_JUMP'
        WHEN seconds<=60 AND meters>100+85*seconds THEN 'EXCESS_SPEED' END AS flag FROM movement
    ), flagged AS (
      INSERT INTO gps_flags(rider_id,kind,distance_m,speed_mps)
      SELECT $1,flag,round(meters)::int,round(meters/greatest(1,seconds))::int FROM classified WHERE flag IS NOT NULL
      ON CONFLICT (rider_id,kind) DO UPDATE SET occurrences=gps_flags.occurrences+1,last_seen=clock_timestamp(),
        distance_m=excluded.distance_m,speed_mps=excluded.speed_mps
    ) SELECT stored,flag FROM classified`,
    values:[rider,point.lng,point.lat,receivedAt,observed]
  });
  return result.flag ? { ok:true,...result } : { ok:true };
}
