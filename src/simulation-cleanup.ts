import type { Pool } from 'pg';
import { transaction } from './db.js';
import { changeStatusInTransaction,lockOrder } from './orders.js';

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
type Candidate = { id:string; restaurant_id:string; customer_id:string; run:string|null };
type Selection = { run?:string; restaurant?:string; customer?:string; apply?:boolean };

// A run tag alone is not sufficient. Verify the exact fixture meal, price,
// idempotency record and generated destination. Require an hour of inactivity.
const eligible = `
  SELECT o.id,o.restaurant_id,o.customer_id,
    CASE WHEN q.key ~ '^tomato-sim(-burst)?:' THEN split_part(q.key,':',2) END AS run
  FROM orders o JOIN actors r ON r.id=o.restaurant_id
  JOIN order_requests q ON q.customer_id=o.customer_id AND q.response->>'id'=o.id::text
  WHERE o.status IN ('PLACED','ACCEPTED','READY')
    AND o.updated_at<statement_timestamp()-interval '1 hour'
    AND o.items='[{"sku":"eval-meal","quantity":1}]'::jsonb AND o.total=1200
    AND CASE WHEN q.key ~ '^tomato-sim-burst:[a-f0-9-]{36}:[0-9]{1,3}$' THEN
      abs(ST_X(o.delivery::geometry)-ST_X(r.pickup::geometry)-0.014*sin(2.4*split_part(q.key,':',3)::int))<0.0000001
      AND abs(ST_Y(o.delivery::geometry)-ST_Y(r.pickup::geometry)-0.014*cos(2.4*split_part(q.key,':',3)::int))<0.0000001
    ELSE
      abs(ST_X(o.delivery::geometry)-ST_X(r.pickup::geometry)-0.01)<0.0000001
      AND abs(ST_Y(o.delivery::geometry)-ST_Y(r.pickup::geometry)-0.01)<0.0000001
      AND (q.key ~ '^tomato-sim:[a-f0-9-]{36}:[0-9]+$' OR
          (q.key ~ '^[a-f0-9-]{36}$' AND o.status='READY'
           AND EXISTS (SELECT FROM dispatch_jobs j WHERE j.order_id=o.id AND j.misses>=3)))
    END
    AND NOT EXISTS (SELECT FROM assignments a WHERE a.order_id=o.id)
    AND NOT EXISTS (SELECT FROM offers f WHERE f.order_id=o.id AND f.state IN ('PENDING','ACCEPTED'))
    AND NOT EXISTS (SELECT FROM dispatch_jobs j WHERE j.order_id=o.id AND j.lease_until>statement_timestamp())`;

export async function cleanup(db:Pool,selection:Selection) {
  const { run,restaurant,customer,apply }=selection;
  for (const id of [run,restaurant,customer]) {
    if (id!==undefined && !uuid.test(id)) throw Error('Expected a lowercase UUID');
  }
  if (Boolean(restaurant)!==Boolean(customer) || (run && restaurant) || (apply && !run && !restaurant)) {
    throw Error('Select one --run or both --restaurant and --customer for a verified legacy simulation');
  }
  const {rows}=await db.query<Candidate>(eligible);
  const selected=rows.filter(row=>run ? row.run===run : restaurant
    ? row.run===null && row.restaurant_id===restaurant && row.customer_id===customer : true);
  const groups=new Map<string, Omit<Candidate,'id'> & {eligible:number}>();
  for (const {restaurant_id,customer_id,run} of selected) {
    const key=[restaurant_id,customer_id,run].join('/');
    const group=groups.get(key) ?? {restaurant_id,customer_id,run,eligible:0};
    group.eligible++;
    groups.set(key,group);
  }
  let cancelled=0;
  if (apply) {
    for (const row of selected) {
      const changed=await transaction(db,async client=>{
        // Serialize with worker, payment and status transitions, then take a fresh snapshot.
        await lockOrder(client,row.id);
        const result=await client.query(eligible+' AND o.id=$1',[row.id]);
        if (!result.rowCount) return false;
        await changeStatusInTransaction(client,row.id,{role:'restaurant',sub:row.restaurant_id,exp:0},'CANCELLED');
        return true;
      });
      if (changed) cancelled++;
    }
  }
  return {dry_run:!apply,groups:[...groups.values()],eligible:selected.length,cancelled};
}
