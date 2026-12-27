import { PassThrough } from 'node:stream';
import type { FastifyReply } from 'fastify';
import type { Pool } from 'pg';
import { missing, type Actor } from './http.js';
import type { Status } from './orders.js';

type Transition = { status: Status; occurred_at: string };
export type TrackingRow = {
  restaurant_id:string; created_at:Date; as_of:Date;
  id: string; status: Status; payment_status: string; ready_at: Date | null; rider_id: string | null;
  received_at: Date | null; stale: boolean; lat: number | null; lng: number | null;
  to_pickup: number | null; to_delivery: number | null; delivery_leg: number;
  shared_pickup: boolean | null; first_leg: number | null; first_from_rider: number | null; between_drops: number | null;
  attempts: number; pending: boolean; transitions: Transition[];
};

export async function readTracking(db: Pool, ids: string[]) {
  const { rows } = await db.query<TrackingRow>({
    name:'tomato-tracking-v1',
    text:`SELECT o.id,o.restaurant_id,o.created_at,statement_timestamp() AS as_of,o.status,o.payment_status,o.ready_at,a.rider_id,l.received_at,
      (l.received_at IS NULL OR l.received_at <= statement_timestamp()-interval '60 seconds') AS stale,
      ST_Y(l.point::geometry) AS lat,ST_X(l.point::geometry) AS lng,
      ST_Distance(l.point,r.pickup,false) AS to_pickup,
      ST_Distance(l.point,o.delivery,false) AS to_delivery,
      ST_Distance(r.pickup,o.delivery,false) AS delivery_leg,
      partner.status='READY' AS shared_pickup,
      CASE WHEN (ST_Distance(r.pickup,partner.delivery,false),partner.id) <
                (ST_Distance(r.pickup,o.delivery,false),o.id)
           THEN ST_Distance(r.pickup,partner.delivery,false) END AS first_leg,
      ST_Distance(l.point,partner.delivery,false) AS first_from_rider,
      ST_Distance(partner.delivery,o.delivery,false) AS between_drops,
      (SELECT json_agg(json_build_object('status',e.status,'occurred_at',e.occurred_at) ORDER BY e.id)
       FROM order_events e WHERE e.order_id=o.id) AS transitions,
      (SELECT count(*)::integer FROM offers f WHERE f.order_id=o.id) AS attempts,
      EXISTS(SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.state='PENDING'
        AND f.expires_at > statement_timestamp()) AS pending
    FROM orders o JOIN actors r ON r.id=o.restaurant_id
    LEFT JOIN assignments a ON a.order_id=o.id
    LEFT JOIN rider_locations l ON l.rider_id=a.rider_id
    LEFT JOIN LATERAL (
      SELECT p.id,p.status,p.delivery FROM offers f JOIN orders p ON p.id=f.order_id
      WHERE f.rider_id=a.rider_id AND f.state='ACCEPTED' AND f.order_id<>o.id
        AND p.restaurant_id=o.restaurant_id AND o.status IN ('READY','PICKED_UP')
      LIMIT 1
    ) partner ON true
    WHERE o.id=ANY($1::uuid[])`,
    values:[ids]
  });
  return rows;
}

type Position = Pick<TrackingRow,'id'|'status'|'rider_id'|'received_at'|'stale'|'lat'|'lng'|'pending'|
  'to_pickup'|'delivery_leg'|'to_delivery'|'shared_pickup'|'first_leg'|'first_from_rider'|'between_drops'>;

export function snapshot(row: Position, citySpeed = 7, roadFactor = 1.25) {
  const { id, status, rider_id, received_at } = row;
  const terminal = status === 'DELIVERED' || status === 'CANCELLED';
  const stale = Boolean(!terminal && rider_id && row.stale);
  const fresh = !terminal && rider_id && !stale && received_at;
  let eta_seconds: number | null = status === 'DELIVERED' ? 0 : null;
  if (fresh) {
    // Match the rider's pickup-first itinerary. Never include the other address in the event.
    const pickup = status === 'READY' || row.shared_pickup;
    const second = row.first_leg != null;
    const direct = pickup ? row.delivery_leg : row.to_delivery!;
    const viaFirst = second ? (pickup ? row.first_leg! : row.first_from_rider!) + row.between_drops! : direct;
    const distance = (pickup ? row.to_pickup! : 0) + viaFirst;
    eta_seconds = Math.ceil(distance * roadFactor / citySpeed + (pickup ? 60 : 0) + (second ? 45 : 0));
  }
  return {
    order_id: id, status, assignment: terminal ? 'closed' : rider_id ? 'assigned' : row.pending ? 'offer_pending' : 'unassigned',
    rider_id: terminal ? null : rider_id, stale, eta_seconds,
    location: !terminal && received_at ? { lat: row.lat, lng: row.lng, received_at } : null
  };
}

type Stream = {
  body: PassThrough;
  actor: Actor;
  last: string;
  lastStatus: Status;
  remove: () => void;
};

type Estimate = { route:'solo'|'batched'; arrival:number };

export function trackingGateway(db: Pool, opts: {
  interval:number; speed:number; roadFactor:number; onError:(e:unknown)=>void;
  onEtaError:(route:Estimate['route'],seconds:number)=>void;
}) {
  const watched = new Map<string, Set<Stream>>();
  // One baseline per continuously watched order on this gateway. Never retain GPS
  // history or let additional subscribers or later estimates skew the sample.
  const estimates = new Map<string,Estimate>();
  let busy = false;
  let heartbeat = 0;

  function emit(connection: Stream, value: ReturnType<typeof snapshot>, row:TrackingRow) {
    const { transitions,as_of:now } = row;
    const fingerprint = JSON.stringify(value);
    if (connection.last === fingerprint) return;
    // Legal transitions never revisit a status. Replay intervening commits without
    // attaching the rider's current position or ETA to a historical status.
    if (connection.lastStatus !== value.status) {
      const previous = transitions.findIndex(event => event.status === connection.lastStatus);
      for (const event of transitions.slice(previous+1,-1)) {
        const data = JSON.stringify({ order_id:value.order_id, ...event });
        connection.body.write(`event: status\ndata: ${data}\n\n`);
      }
      connection.lastStatus = value.status;
    }
    connection.last = fingerprint;
    // Compare against the delivery event, not the next poll. Both timestamps
    // come from PostgreSQL, so API host clock skew does not affect the error.
    const etaAt = value.eta_seconds === null ? null : new Date(now.getTime()+value.eta_seconds*1000);
    if (row.status==='PICKED_UP' && !row.shared_pickup && etaAt && !estimates.has(row.id)) {
      estimates.set(row.id,{route:row.shared_pickup===null ? 'solo' : 'batched',arrival:etaAt.getTime()});
    }
    if (row.status==='DELIVERED') {
      const estimate = estimates.get(row.id);
      const delivered = transitions.find(event=>event.status==='DELIVERED');
      estimates.delete(row.id);
      if (estimate && delivered) {
        opts.onEtaError(estimate.route,Math.abs(estimate.arrival-Date.parse(delivered.occurred_at))/1000);
      }
    }
    const body = JSON.stringify({
      ...value, as_of: now, eta_at:etaAt,
      location_age_seconds: value.location ? Math.max(0, Math.floor((now.getTime()-value.location.received_at.getTime())/1000)) : null
    });
    connection.body.write(`event: tracking\ndata: ${body}\n\n`);
    if (value.status === 'CANCELLED' || value.status === 'DELIVERED') connection.remove();
  }

  async function tick() {
    if (busy || !watched.size) return;
    busy = true;
    try {
      // A subscriber arriving during the query already has its own fresh snapshot.
      const recipients = new Map(Array.from(watched, ([id,streams]) => [id,Array.from(streams)]));
      const rows = await readTracking(db,[...recipients.keys()]);
      const now = Date.now();
      const sendHeartbeat = now - heartbeat >= 15000;
      if (sendHeartbeat) heartbeat = now;
      for (const row of rows) {
        const value = snapshot(row,opts.speed,opts.roadFactor);
        for (const connection of recipients.get(row.id) ?? []) {
          const { body } = connection;
          if (body.writableEnded || body.destroyed) continue;
          if (connection.actor.exp*1000 <= now || body.readableLength + body.writableLength > 65536) connection.remove();
          else {
            emit(connection,value,row);
            if (sendHeartbeat && !body.writableEnded) body.write(': heartbeat\n\n');
          }
        }
      }
    } catch (error) { opts.onError(error); }
    finally { busy = false; }
  }

  const timer = setInterval(() => void tick(),opts.interval);
  timer.unref();
  return {
    async subscribe(id: string, actor: Actor, reply: FastifyReply) {
      const [row] = await readTracking(db,[id]);
      if (!row) throw missing();
      if (reply.raw.destroyed) return;
      const streams = watched.get(id) ?? new Set<Stream>();
      watched.set(id,streams);
      const body = new PassThrough();
      const connection: Stream = { body, actor, last:'', lastStatus:row.status, remove() {
        streams.delete(connection);
        if (!streams.size && watched.get(id) === streams) {
          watched.delete(id);
          estimates.delete(id);
        }
        if (!body.writableEnded && !body.destroyed) body.end();
      } };
      streams.add(connection);
      body.once('close',connection.remove);
      emit(connection,snapshot(row,opts.speed,opts.roadFactor),row);
      return reply.headers({
        'Content-Type':'text/event-stream; charset=utf-8', 'Cache-Control':'no-cache, no-transform',
        'X-Accel-Buffering':'no'
      }).send(body);
    },
    close() {
      clearInterval(timer);
      for (const streams of watched.values()) for (const connection of streams) connection.remove();
    }
  };
}
