import type { FastifyReply } from 'fastify';
import type { ServerResponse } from 'node:http';
import type { Pool } from 'pg';
import type { Actor } from './http.js';
import type { Status } from './orders.js';

type Transition = { status: Status; occurred_at: string };
type TrackingRow = {
  id: string; status: Status; payment_status: string; ready_at: Date | null; rider_id: string | null;
  received_at: Date | null; stale: boolean; lat: number | null; lng: number | null;
  to_pickup: number | null; to_delivery: number | null; delivery_leg: number;
  attempts: number; pending: boolean; transitions: Transition[];
};

export async function readTracking(db: Pool, ids: string[]) {
  const { rows } = await db.query<TrackingRow>(
    `SELECT o.id,o.status,o.payment_status,o.ready_at,a.rider_id,l.received_at,
      (l.received_at IS NULL OR l.received_at <= statement_timestamp()-interval '60 seconds') AS stale,
      ST_Y(l.point::geometry) AS lat,ST_X(l.point::geometry) AS lng,
      ST_Distance(l.point,r.pickup,false) AS to_pickup,
      ST_Distance(l.point,o.delivery,false) AS to_delivery,
      ST_Distance(r.pickup,o.delivery,false) AS delivery_leg,
      (SELECT json_agg(json_build_object('status',e.status,'occurred_at',e.occurred_at) ORDER BY e.id)
       FROM order_events e WHERE e.order_id=o.id) AS transitions,
      (SELECT count(*)::integer FROM offers f WHERE f.order_id=o.id) AS attempts,
      EXISTS(SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.state='PENDING'
        AND f.expires_at > statement_timestamp()) AS pending
    FROM orders o JOIN actors r ON r.id=o.restaurant_id
    LEFT JOIN assignments a ON a.order_id=o.id
    LEFT JOIN rider_locations l ON l.rider_id=a.rider_id
    WHERE o.id=ANY($1::uuid[])`, [ids]
  );
  return rows;
}

export function snapshot(row: TrackingRow, citySpeed = 7, roadFactor = 1.25) {
  const { id, status, rider_id, received_at } = row;
  const terminal = status === 'DELIVERED' || status === 'CANCELLED';
  const stale = Boolean(!terminal && rider_id && row.stale);
  const fresh = !terminal && rider_id && !stale && received_at;
  let eta_seconds: number | null = status === 'DELIVERED' ? 0 : null;
  if (fresh) {
    const distance = status === 'PICKED_UP' ? row.to_delivery! : row.to_pickup! + row.delivery_leg;
    eta_seconds = Math.ceil(distance * roadFactor / citySpeed + (status === 'READY' ? 60 : 0));
  }
  return {
    order_id: id, status, assignment: terminal ? 'closed' : rider_id ? 'assigned' : row.pending ? 'offer_pending' : 'unassigned',
    rider_id: terminal ? null : rider_id, stale, eta_seconds,
    location: !terminal && received_at ? { lat: row.lat, lng: row.lng, received_at } : null
  };
}

type Stream = {
  response: ServerResponse;
  actor: Actor;
  last: string;
  lastStatus: Status;
  remove: () => void;
};

export function trackingGateway(db: Pool, opts: { interval: number; speed: number; roadFactor: number; onError: (e: unknown) => void }) {
  const watched = new Map<string, Set<Stream>>();
  let busy = false;
  let heartbeat = 0;

  function emit(connection: Stream, value: ReturnType<typeof snapshot>, transitions: Transition[]) {
    const fingerprint = JSON.stringify(value);
    if (connection.last === fingerprint) return;
    // Legal transitions never revisit a status. Replay intervening commits without
    // attaching the rider's current position or ETA to a historical status.
    if (connection.lastStatus !== value.status) {
      const previous = transitions.findIndex(event => event.status === connection.lastStatus);
      for (const event of transitions.slice(previous+1,-1)) {
        const data = JSON.stringify({ order_id:value.order_id, ...event });
        connection.response.write(`event: status\ndata: ${data}\n\n`);
      }
      connection.lastStatus = value.status;
    }
    connection.last = fingerprint;
    const now = new Date();
    const body = JSON.stringify({
      ...value, as_of: now, eta_at: value.eta_seconds === null ? null : new Date(now.getTime() + value.eta_seconds*1000),
      location_age_seconds: value.location ? Math.max(0, Math.floor((now.getTime()-value.location.received_at.getTime())/1000)) : null
    });
    connection.response.write(`event: tracking\ndata: ${body}\n\n`);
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
          if (connection.response.writableEnded || connection.response.destroyed) continue;
          if (connection.actor.exp*1000 <= now || connection.response.writableLength > 65536) connection.remove();
          else {
            emit(connection,value,row.transitions);
            if (sendHeartbeat && !connection.response.writableEnded) connection.response.write(': heartbeat\n\n');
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
      if (!row || reply.raw.destroyed) return;
      const streams = watched.get(id) ?? new Set<Stream>();
      watched.set(id,streams);
      reply.hijack();
      const response = reply.raw;
      response.writeHead(200, {
        'Content-Type':'text/event-stream; charset=utf-8', 'Cache-Control':'no-cache, no-transform',
        'X-Accel-Buffering':'no'
      });
      const connection: Stream = { response, actor, last: '', lastStatus:row.status, remove() {
        streams.delete(connection);
        if (!streams.size && watched.get(id) === streams) watched.delete(id);
        if (!response.writableEnded && !response.destroyed) response.end();
      } };
      streams.add(connection);
      response.once('close',connection.remove);
      response.once('error',connection.remove);
      emit(connection,snapshot(row,opts.speed,opts.roadFactor),row.transitions);
    },
    close() {
      clearInterval(timer);
      for (const streams of watched.values()) for (const connection of streams) connection.remove();
    }
  };
}
