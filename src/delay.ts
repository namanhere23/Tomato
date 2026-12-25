import type { Pool } from 'pg';
import { snapshot, type TrackingRow } from './tracking.js';

type Trip = { restaurant_id:string; meters:number; kitchen:number; assigned:number; travel:number };
type Config = { speed:number; roadFactor:number; targetMinutes?:number };

function median(values:number[]) {
  const sorted = values.sort((a,b)=>a-b);
  const mid = Math.floor(sorted.length/2);
  return sorted.length%2 ? sorted[mid] : (sorted[mid-1]+sorted[mid])/2;
}

// Bounded nearest-neighbour regression. Use live route ETA once assigned.
export async function predictions(db:Pool,rows:TrackingRow[],config:Config) {
  const restaurants = [...new Set(rows.filter(r=>!['DELIVERED','CANCELLED'].includes(r.status)).map(r=>r.restaurant_id))];
  const history = new Map<string,Trip[]>();
  if (restaurants.length) {
    const result = await db.query<Trip>(`
      SELECT r.id AS restaurant_id,ST_Distance(r.pickup,o.delivery,false) AS meters,
        extract(epoch FROM o.ready_at-confirmed.occurred_at)::float8 AS kitchen,
        extract(epoch FROM a.accepted_at-o.ready_at)::float8 AS assigned,
        extract(epoch FROM o.updated_at-a.accepted_at)::float8 AS travel
      FROM actors r CROSS JOIN LATERAL (
        SELECT id,delivery,ready_at,updated_at FROM orders
        WHERE restaurant_id=r.id AND status='DELIVERED' AND ready_at IS NOT NULL
          AND updated_at>=statement_timestamp()-interval '30 days'
        ORDER BY updated_at DESC LIMIT 100
      ) o JOIN assignments a ON a.order_id=o.id
      CROSS JOIN LATERAL (
        SELECT occurred_at FROM order_events
        WHERE order_id=o.id AND status='ACCEPTED' AND occurred_at<=o.ready_at
        ORDER BY id LIMIT 1
      ) confirmed WHERE r.id=ANY($1::uuid[])`,[restaurants]);
    for (const trip of result.rows) {
      if (!history.has(trip.restaurant_id)) history.set(trip.restaurant_id,[]);
      history.get(trip.restaurant_id)!.push(trip);
    }
  }
  return rows.map(row => {
    const value = snapshot(row,config.speed,config.roadFactor);
    const target = (config.targetMinutes ?? 30)*60;
    const age = Math.max(0,(row.as_of.getTime()-row.created_at.getTime())/1000);
    const readyAge = row.ready_at ? Math.max(0,(row.as_of.getTime()-row.ready_at.getTime())/1000) : 0;
    const samples = [...(history.get(row.restaurant_id) ?? [])]
      .sort((a,b)=>Math.abs(a.meters-row.delivery_leg)-Math.abs(b.meters-row.delivery_leg)).slice(0,15);
    const trained = samples.length>=5;
    const kitchen = trained ? median(samples.map(t=>t.kitchen)) : 12*60;
    const dispatch = trained ? median(samples.map(t=>t.assigned)) : 60;
    const travel = trained ? median(samples.map(t=>t.travel)) : 60+row.delivery_leg*config.roadFactor/config.speed;
    const closed = row.status==='DELIVERED' || row.status==='CANCELLED';
    const noRider = row.status==='READY' && !row.rider_id;
    const waiting = noRider && (row.attempts>=2 || readyAge>=60);
    // Only time since restaurant acceptance counts against the kitchen.
    // Keep the full order age for the customer-facing delivery target.
    const accepted = row.transitions.find(event=>event.status==='ACCEPTED');
    const prepAge = row.status==='ACCEPTED' && accepted
      ? Math.max(0,(row.as_of.getTime()-Date.parse(accepted.occurred_at))/1000) : 0;
    const preparing = prepAge>kitchen;
    const prepLeft = row.ready_at ? 0 : Math.max(0,kitchen-prepAge);
    const remaining = value.eta_seconds ?? (prepLeft + Math.max(15,dispatch-readyAge) + travel);
    // A stale GPS fix cannot support a numeric arrival prediction.
    const delay = closed || value.stale ? null : Math.max(0,Math.ceil((age+remaining-target)/60));
    const high = value.stale || age>=target || (delay ?? 0)>=5 || (readyAge>=120 && noRider);
    const medium = (delay ?? 0)>0 || waiting || preparing || age+remaining>=0.85*target;
    const risk = closed ? 'NONE' : high ? 'HIGH' : medium ? 'MEDIUM' : 'LOW';
    const [reason,action] = closed ? ['CLOSED','NONE']
      : value.stale ? ['RIDER_LOCATION_STALE',row.status==='PICKED_UP'?'CONTACT_RIDER':'CHECK_RIDER_CONNECTION']
      : waiting ? ['DISPATCH_WAIT','REVIEW_RIDER_SUPPLY']
      : row.payment_status==='PENDING' ? ['PAYMENT_PENDING','VERIFY_PAYMENT']
      : row.status==='PLACED' ? ['RESTAURANT_CONFIRMATION_PENDING',risk==='LOW'?'NONE':'CONTACT_RESTAURANT']
      : preparing ? ['PREPARATION_OVERRUN','CONTACT_RESTAURANT']
      : risk!=='LOW' ? ['DELIVERY_WINDOW','MONITOR_ETA'] : ['ON_TRACK','NONE'];
    return { order_id:row.id,status:row.status,delay_risk:risk,reason,recommended_action:action,
      estimated_delay_minutes:delay,target_minutes:target/60,age_seconds:Math.floor(age),
      history_samples:samples.length,baseline:closed?'NONE':trained?'NEAREST_TRIPS':'DEFAULT',
      eta_seconds:value.eta_seconds };
  });
}
