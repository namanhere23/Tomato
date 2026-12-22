import type { FastifyReply, FastifyRequest } from 'fastify';
import { ApiError, object, text } from './http.js';

type Bucket = { tokens:number; at:number };

// Each endpoint keeps a bounded, process-local map. Evict the least recently
// used key when full. After one idle minute the bucket is fully replenished.
export function rateLimit(perMinute:number, key:(request:FastifyRequest)=>string,
                          now = () => performance.now(), maxKeys = 20000) {
  const buckets = new Map<string,Bucket>();
  const msPerToken = 60000/perMinute;
  return async (request:FastifyRequest,reply:FastifyReply) => {
    const id = key(request);
    const time = now();
    const old = buckets.get(id);
    const tokens = old ? Math.min(perMinute,old.tokens+(time-old.at)/msPerToken) : perMinute;
    const accept = tokens>=1;
    const remaining = accept ? tokens-1 : tokens;
    // Map iteration is insertion ordered. Refreshing a key keeps the oldest key first.
    buckets.delete(id);
    if (buckets.size>=maxKeys) buckets.delete(buckets.keys().next().value!);
    buckets.set(id,{ tokens:remaining,at:time });
    reply.header('X-RateLimit-Limit',perMinute).header('X-RateLimit-Remaining',Math.floor(remaining));
    if (!accept) {
      reply.header('Retry-After',Math.max(1,Math.ceil((1-tokens)*msPerToken/1000)));
      throw new ApiError(429,'RATE_LIMITED','Too many requests. Retry after the indicated delay.');
    }
  };
}

export const actorLimit = (perMinute:number) => rateLimit(perMinute,request => request.user.sub);
export const limitedResponse = {
  429:{ description:'Rate limited. Retry-After gives the delay in seconds.',
    ...object({ error:object({ code:text(1,64),message:text(1,256),request_id:text(1,256) }) }) }
};
