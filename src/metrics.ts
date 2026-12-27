import { Registry, Histogram, Gauge, Counter } from '@prometheus-io/client';
import type { FastifyInstance } from 'fastify';
import type { Pool } from 'pg';
import { totals } from './operations.js';

const descriptions = {
  active_orders:'Orders still open', delivered_24h:'Orders delivered in the past 24 hours',
  queue_depth:'Outstanding dispatch jobs including pending offers',
  online_riders:'Fresh rider locations', available_riders:'Online riders without reservations',
  batched_riders:'Online riders carrying two assigned orders',
  rider_utilization_ratio:'Fraction of online riders with active reservations',
  assignment_mean_seconds:'Mean READY to current acceptance over the last 24 hours',
  assignment_p95_seconds:'P95 READY to current acceptance over the last 24 hours',
  dispatch_success_ratio:'Fraction of non-cancelled orders ready in the past day with an assignment',
  offer_expiration_ratio:'Fraction of decided offers that expired among offers created in the past day',
  escalations:'Open in-transit rider alerts', requeued_24h:'Offline requeues in the past day',
  gps_anomalies:'Recorded GPS flags',worker_age_seconds:'Time since last successful recovery sweep',
  worker_up:'Worker completed a recovery sweep in the last 20 seconds'
};

export function monitoring(app:FastifyInstance,db:Pool) {
  const registry = new Registry();
  const registers = [registry];
  const duration = new Histogram({
    name:'tomato_http_request_duration_seconds',help:'HTTP duration including streaming time',
    labelNames:['method','route','status'] as const,buckets:[.01,.05,.1,.25,.5,1,2.5,5,10,30],registers
  });
  const etaError = new Histogram({
    name:'tomato_eta_absolute_error_seconds',
    help:'Absolute error of the first fresh tracked ETA after pickup versus the recorded delivery time.',
    labelNames:['route_type'] as const,buckets:[5,15,30,45,60,90,120,180,300,600,900,1800],registers
  });
  const tokens = new Counter({ name:'tomato_ai_tokens_total',help:'Provider-reported token usage',registers });
  const decisions = new Counter({ name:'tomato_support_answers_total',help:'Answer selection method',
    labelNames:['source'] as const,registers });
  decisions.inc({source:'muse'},0);
  decisions.inc({source:'fallback'},0);
  const gauges = Object.entries(descriptions).map(([key,help])=>({
    key,metric:new Gauge({ name:'tomato_'+key,help,registers })
  }));
  app.addHook('onResponse',async (request,reply)=>{
    const route = request.routeOptions.url;
    if (route?.startsWith('/api/')) {
      duration.observe({ method:request.method,route,status:String(reply.statusCode) },reply.elapsedTime/1000);
    }
  });
  return {
    onEtaError:(route:'solo'|'batched',seconds:number)=>etaError.observe({route_type:route},seconds),
    onUsage:(count:number)=>tokens.inc(count),
    onDecision:(used:boolean)=>decisions.inc({source:used?'muse':'fallback'}),
    async scrape() {
      const report:Record<string,number|null> = await totals(db);
      for (const { key,metric } of gauges) metric.set(report[key] ?? NaN);
      return registry.metrics();
    },
    contentType:registry.contentType
  };
}
