import type { Pool } from 'pg';
import { transaction } from './db.js';

// A sweep locks the same order row as acceptance, pickup and cancellation.
// Recheck the location under its own lock after waiting for a concurrent ping.
export async function recoverOffline(db:Pool, graceSeconds=30) {
  return transaction(db,async client => {
    await client.query(`UPDATE rider_incidents i SET resolved_at=clock_timestamp()
      WHERE i.resolved_at IS NULL AND (
        EXISTS (SELECT FROM rider_locations l WHERE l.rider_id=i.rider_id
          AND l.received_at>statement_timestamp()-interval '60 seconds')
        OR NOT EXISTS (SELECT FROM offers f WHERE f.id=i.offer_id AND f.state='ACCEPTED'))`);
    const threshold = 60+graceSeconds;
    const { rows } = await client.query(`
      SELECT o.id,o.status,a.rider_id,a.offer_id,a.accepted_at
      FROM offers f JOIN assignments a ON a.offer_id=f.id JOIN orders o ON o.id=a.order_id
      LEFT JOIN rider_locations l ON l.rider_id=a.rider_id
      WHERE f.state='ACCEPTED' AND o.status IN ('READY','PICKED_UP')
        AND coalesce(l.received_at,a.accepted_at)<=statement_timestamp()-$1*interval '1 second'
        AND NOT EXISTS (SELECT FROM rider_incidents i WHERE i.offer_id=f.id AND i.resolved_at IS NULL)
      ORDER BY a.rider_id,o.id LIMIT 32 FOR UPDATE OF o SKIP LOCKED`,[threshold]);
    for (const row of rows) {
      const { rows:[location] } = await client.query(
        `SELECT received_at,received_at>clock_timestamp()-$2*interval '1 second' AS recovered
         FROM rider_locations WHERE rider_id=$1 FOR UPDATE`,[row.rider_id,threshold]);
      if (location?.recovered) continue;
      const release = row.status==='READY';
      const incident = await client.query(
        `INSERT INTO rider_incidents(order_id,rider_id,offer_id,accepted_at,last_ping,kind,resolved_at)
         SELECT order_id,rider_id,offer_id,accepted_at,$3,$4,CASE WHEN $5 THEN clock_timestamp() END
         FROM assignments WHERE order_id=$1 AND offer_id=$2 ON CONFLICT DO NOTHING`,
        [row.id,row.offer_id,location?.received_at,release?'REQUEUED':'OFFLINE_IN_TRANSIT',release]);
      if (!release || !incident.rowCount) continue;
      await client.query("UPDATE offers SET state='CANCELLED',ended_at=clock_timestamp() WHERE id=$1",[row.offer_id]);
      await client.query('DELETE FROM assignments WHERE order_id=$1 AND offer_id=$2',[row.id,row.offer_id]);
      await client.query('INSERT INTO dispatch_jobs(order_id,tried_riders) VALUES ($1,ARRAY[$2::uuid])',[row.id,row.rider_id]);
    }
    await client.query(`INSERT INTO dispatch_health(last_sweep) VALUES (clock_timestamp())
      ON CONFLICT (singleton) DO UPDATE SET last_sweep=excluded.last_sweep`);
  });
}
