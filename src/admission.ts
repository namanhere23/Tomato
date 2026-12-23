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
  // Wait for the request body before taking a slot. A slow or interrupted
  // upload has no database work to do and may never reach onSend.
  app.addHook('preValidation',async (request,reply) => {
    const route = request.routeOptions.url;
    // The offer inbox already serializes reads in batches. AI may spend 20s
    // waiting for an external provider without holding a database connection.
    if (!route?.startsWith('/api/') || route==='/api/riders/:id/offers' || route==='/api/support/ask') return;
    if (reply.raw.destroyed) throw busy();
    const admit = () => {
      active.add(request);
      // A disconnected peer can bypass both onSend and onResponse.
      reply.raw.once('close',() => release(request));
    };
    if (active.size<capacity) return admit();
    if (queue.size>=maxWaiting) throw busy();
    await new Promise<void>((resolve,reject) => {
      const clear = () => {
        clearTimeout(timer);
        queue.delete(enter);
        reply.raw.off('close',cancel);
      };
      const enter = () => {
        clear();
        admit();
        resolve();
      };
      const cancel = () => {
        clear();
        reject(busy());
      };
      const timer = setTimeout(cancel,waitMs);
      reply.raw.once('close',cancel);
      queue.add(enter);
    });
    if (reply.raw.destroyed) {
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
