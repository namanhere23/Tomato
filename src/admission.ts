import type { FastifyInstance, FastifyRequest } from 'fastify';
import { busy } from './http.js';

// Wait outside pg-pool so acquisition timers only run when a request can do work.
// Each API transaction holds at most one client. The worker has its own pool.
export function databaseAdmission(app:FastifyInstance, capacity:number, maxWaiting=256, waitMs=8000) {
  const active = new Set<FastifyRequest>();
  const queue = new Set<() => void>();
  function release(request:FastifyRequest) {
    if (!active.delete(request)) return;
    queue.values().next().value?.();
  }
  app.addHook('onRequest',async request => {
    const route = request.routeOptions.url;
    // The offer inbox already serializes reads in batches. AI may spend 20s
    // waiting for an external provider without holding a database connection.
    if (!route?.startsWith('/api/') || route==='/api/riders/:id/offers' || route==='/api/support/ask') return;
    if (active.size<capacity) {
      active.add(request);
      return;
    }
    if (queue.size>=maxWaiting) throw busy();
    await new Promise<void>((resolve,reject) => {
      const enter = () => {
        clearTimeout(timer);
        queue.delete(enter);
        active.add(request);
        resolve();
      };
      const timer = setTimeout(() => {
        queue.delete(enter);
        reject(busy());
      },waitMs);
      queue.add(enter);
    });
    if (request.raw.destroyed && !request.raw.complete) {
      release(request);
      throw busy();
    }
  });
  // Release when the handler completes, before SSE starts streaming.
  app.addHook('onSend',async (request,_reply,payload) => {
    release(request);
    return payload;
  });
  app.addHook('onResponse',async request => release(request));
  app.addHook('onError',async request => release(request));
}
