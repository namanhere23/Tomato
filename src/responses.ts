import { coordinates, object, uuid } from './http.js';
import { statuses } from './orders.js';

const string = { type:'string' } as const;
const integer = { type:'integer' } as const;
const number = { type:'number' } as const;
const boolean = { type:'boolean' } as const;
const timestamp = { type:'string',format:'date-time' } as const;
const choices = (...values:string[]) => ({ type:'string' as const,enum:values });
const nullable = <T extends object>(schema:T) => ({ ...schema,nullable:true });
export const array = (items:unknown) => ({ type:'array',items });

const error = object({ error:object({ code:string,message:string,request_id:string }) });
const descriptions = {
  400:'Invalid input or malformed request.',
  401:'Missing, invalid or expired credentials or webhook signature.',
  403:'Role cannot perform this action.',
  404:'Resource does not exist or is not visible to this actor.',
  409:'Request conflicts with the current state or an earlier request.',
  415:'Unsupported content type.',
  429:'Rate limited. Retry-After gives the delay in seconds.',
  503:'Service temporarily unavailable.'
};
export function errors(...codes:(keyof typeof descriptions)[]) {
  return {
    default:{ ...error,description:'Request failed. Use request_id to correlate server logs.' },
    ...Object.fromEntries(codes.map(code=>[code,{ ...error,description:descriptions[code] }]))
  };
}

export const ok = object({ ok:boolean });
export const order = object({
  id:uuid,status:choices(...statuses),total:{ ...integer,description:'Total in minor currency units.' },
  payment_status:choices('PENDING','PAID','REFUNDED'),restaurant_id:uuid,
  rider_id:{ ...nullable(uuid),description:'Active rider only. Null before assignment and after closure.' },
  updated_at:timestamp
});
export const acceptance = object({ order_id:uuid,offer_id:uuid,rider_id:uuid });
const flags = ['STALE_PING','CLOCK_SKEW','POSITION_JUMP','EXCESS_SPEED'];
export const location = object({
  ok:boolean,stored:{ ...boolean,description:'False when an old or future sample is ignored.' },
  flag:choices(...flags)
},['ok']);

export const forecast = object({
  order_id:uuid,status:choices(...statuses),delay_risk:choices('NONE','LOW','MEDIUM','HIGH'),
  reason:choices('CLOSED','RIDER_LOCATION_STALE','DISPATCH_WAIT','PAYMENT_PENDING',
    'RESTAURANT_CONFIRMATION_PENDING','PREPARATION_OVERRUN','DELIVERY_WINDOW','ON_TRACK'),
  recommended_action:choices('NONE','CONTACT_RIDER','CHECK_RIDER_CONNECTION','REVIEW_RIDER_SUPPLY',
    'VERIFY_PAYMENT','CONTACT_RESTAURANT','MONITOR_ETA'),
  estimated_delay_minutes:nullable(integer),target_minutes:number,age_seconds:integer,
  history_samples:integer,baseline:choices('NONE','NEAREST_TRIPS','DEFAULT'),eta_seconds:nullable(integer)
});
const trackingFields = {
  order_id:uuid,status:choices(...statuses),assignment:choices('closed','assigned','offer_pending','unassigned'),
  rider_id:nullable(uuid),stale:boolean,eta_seconds:nullable(integer),
  location:nullable(object({ ...coordinates.properties,received_at:timestamp }))
};
export const support = object({
  answer:string,delay_reason:choices('PAYMENT_PENDING','RESTAURANT_CONFIRMATION_PENDING','RESTAURANT_PREPARING',
    'RIDER_OFFER_PENDING','AWAITING_RIDER','RIDER_LOCATION_STALE','UNKNOWN'),
  support:{ oneOf:[
    object({ source:choices('fallback') }),
    object({ source:choices('muse'),model:string,tool:choices('get_order_facts') })
  ] },
  forecast,...trackingFields
});

// The SSE wire format is text. The data line in each named event is JSON.
export const eventSchemas = {
  TrackingSnapshot:object({ ...trackingFields,as_of:timestamp,eta_at:nullable(timestamp),location_age_seconds:nullable(integer) }),
  StatusEvent:object({ order_id:uuid,status:choices(...statuses),occurred_at:timestamp })
};
export const stream = {
  description:'Server-sent events. Each data line contains a TrackingSnapshot (tracking) or StatusEvent (status).',
  content:{ 'text/event-stream':{ schema:{ type:'string' } } }
};
export const metrics = {
  description:'Prometheus text exposition.',content:{ 'text/plain':{ schema:{ type:'string' } } }
};

export const pressure = object({
  waiting_orders:integer,idle_riders:integer,surge:boolean,radius_m:number,max_detour_m:number,max_detour_ratio:number
});
const stats = object({
  active_orders:integer,delivered_24h:integer,queue_depth:integer,online_riders:integer,
  available_riders:integer,batched_riders:integer,rider_utilization_ratio:nullable(number),
  assignment_mean_seconds:nullable(number),assignment_p95_seconds:nullable(number),
  dispatch_success_ratio:nullable(number),offer_expiration_ratio:nullable(number),
  escalations:integer,requeued_24h:integer,gps_anomalies:integer,worker_age_seconds:nullable(number),
  worker_up:{ type:'integer',enum:[0,1] }
});
export const operations = object({
  as_of:timestamp,stats,risks:array(forecast),
  riders:array(object({ rider_id:uuid,...coordinates.properties,received_at:timestamp,load:integer,assigned:integer })),
  areas:array(object({ id:uuid,...coordinates.properties,...pressure.properties })),
  flags:array(object({ rider_id:uuid,kind:choices('INVALID_COORDINATES',...flags),occurrences:integer,
    last_seen:timestamp,distance_m:nullable(integer),speed_mps:nullable(integer) })),
  incidents:array(object({ order_id:uuid,rider_id:uuid,kind:choices('REQUEUED','OFFLINE_IN_TRANSIT'),
    created_at:timestamp,resolved_at:nullable(timestamp) }))
});
