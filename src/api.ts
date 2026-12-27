import { readFile } from 'node:fs/promises';
import { databaseAdmission } from './admission.js';
import { operations, workerReady } from './operations.js';
import { monitoring } from './metrics.js';
import { predictions } from './delay.js';
import Fastify from 'fastify';
import type { FastifyInstance, FastifyRequest, FastifyServerOptions } from 'fastify';
import swagger from '@fastify/swagger';
import swaggerUi from '@fastify/swagger-ui';
import type { Pool } from 'pg';
import { actorCredentials, seedActors, type ActorSeed } from './actors.js';
import { acceptOffer, offerInbox } from './dispatch.js';
import { ApiError, auth, bearer, coordinates, idParam, installErrors, int, missing, object, text, uuid } from './http.js';
import { flagGps, ping, type Ping } from './location.js';
import { changeStatus, createOrder, orderJson, readOrder, statuses, type CreateOrder, type Status } from './orders.js';
import { parseSignedPayment, paymentWebhook, type Webhook } from './payments.js';
import { askSupport, type SupportOpts } from './support.js';
import { actorLimit, rateLimit } from './rate-limit.js';
import { dispatchPressure, riderRoute } from './routing.js';
import * as responses from './responses.js';
import { trackingGateway, readTracking } from './tracking.js';

export type ApiConfig = {
  jwtSecret: string; paymentSecret: string; evalHooks: boolean; logger?: boolean;
  dispatchRadius?: number; trackingInterval?: number; support: SupportOpts;
};
const nonBlankText = (maxLength:number) => ({ ...text(1,maxLength),pattern:'\\S' });
const actorSchema = object({ id: uuid, token: text(1,4096) });
const paymentSchema = object({
  id: { ...nonBlankText(200),not:{ pattern:'\\u0000' } }, type: { const: 'payment.succeeded' },
  data: object({ order_id: uuid, amount: int(1,2147483647) })
});
const { array,errors } = responses;
const readErrors = errors(400,401,403,404,503);
const limitedReads = errors(400,401,403,404,429,503);
const writeErrors = errors(400,401,403,404,409,503);

export const apiServerOptions = {
  bodyLimit:65536, ajv:{ customOptions:{ removeAdditional:false, coerceTypes:false } }
} satisfies FastifyServerOptions;

export async function buildApi(db: Pool, config: ApiConfig) {
  return registerApi(Fastify({ ...apiServerOptions,logger:config.logger ?? false }),db,config);
}

export async function registerApi(app: FastifyInstance, db: Pool, config: ApiConfig) {
  installErrors(app);
  const listOffers = offerInbox(db);
  databaseAdmission(app,db.options.max ?? 8);
  await app.register(swagger,{
    openapi: { info: { title: 'Tomato Live', version: '1.0.0' }, components: {
      schemas:responses.eventSchemas,
      securitySchemes: { bearerAuth: { type:'http',scheme:'bearer',bearerFormat:'JWT' } }
    } }
  });
  await app.register(swaggerUi,{ routePrefix:'/docs' });
  const { sign,signedIn } = auth(config.jwtSecret);
  const metrics = monitoring(app,db);
  const support = { ...config.support,onUsage:metrics.onUsage,onDecision:metrics.onDecision };

  for (const [path,file,type] of [
    ['/dashboard','index.html','text/html'],
    ['/dashboard/app.js','app.js','application/javascript'],
    ['/dashboard/app.css','app.css','text/css']
  ]) {
    app.get(path,{ schema:{ hide:true } },async (_request,reply)=>{
      const bytes = await readFile(new URL(`../../dashboard/${file}`,import.meta.url));
      return reply.header('Content-Security-Policy', "default-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'")
        .header('X-Content-Type-Options','nosniff').type(type+'; charset=utf-8').send(bytes);
    });
  }
  app.get('/dashboard/',{ schema:{ hide:true } },async (_request,reply)=>reply.redirect('/dashboard'));
  app.get('/metrics',{
    preHandler:[signedIn('admin'),actorLimit(60)],schema:{ security:bearer,summary:'Prometheus metrics for operations',
      response:{ ...errors(401,403,429,503),200:responses.metrics } }
  },async (_request,reply)=>reply.header('Cache-Control','no-store').type(metrics.contentType).send(await metrics.scrape()));
  app.get('/api/admin/operations',{
    preHandler:[signedIn('admin'),actorLimit(30)],schema:{ security:bearer,summary:'Current operations dashboard data',
      response:{ ...errors(401,403,429,503),200:responses.operations } }
  },async (_request,reply)=>{
    reply.header('Cache-Control','no-store');
    return operations(db,config);
  });
  app.get<{ Params:{ id:string } }>('/api/orders/:id/delay',{
    preHandler:[signedIn(),actorLimit(60)],schema:{ security:bearer,params:idParam,
      summary:'Delivery risk using recent comparable trips and live tracking',
      response:{ ...limitedReads,200:responses.forecast } }
  },async (request,reply)=>{
    reply.header('Cache-Control','no-store');
    const order = await readOrder(db,request.params.id,request.user);
    const [forecast] = await predictions(db,await readTracking(db,[order.id]),config.support);
    return forecast;
  });
  const tracking = trackingGateway(db,{ interval:config.trackingInterval ?? 1000,
    speed:config.support.speed,roadFactor:config.support.roadFactor,
    onEtaError:metrics.onEtaError,
    onError:err => app.log.error({ err },'Tracking poll failed') });
  app.addHook('preClose',async () => tracking.close());

  app.get('/healthz',{ schema:{ summary:'Database and migration readiness',
    response:{ ...errors(503),200:responses.ok }
  } }, async (_request,reply) => {
    reply.header('Cache-Control','no-store');
    const result = await db.query('SELECT 1 FROM schema_migrations WHERE version=3');
    if (!result.rowCount) throw new ApiError(503,'MIGRATION_REQUIRED','Run the latest database migration');
    return { ok:true };
  });

  app.get('/healthz/worker',{ schema:{
    summary:'Dispatch worker readiness',
    description:'At least one worker must have completed a sweep within the last 20 seconds.',
    response:{ ...errors(503),200:responses.ok }
  } }, async (request,reply) => {
    reply.header('Cache-Control','no-store');
    const ready = await workerReady(db).catch(err=>{
      request.log.warn({err},'Could not read dispatch heartbeat');
      return false;
    });
    if (!ready) throw new ApiError(503,'WORKER_UNAVAILABLE','No recent dispatch worker heartbeat');
    return { ok:true };
  });

  if (config.evalHooks) app.post<{ Body: ActorSeed }>('/api/eval/actors',{
    preHandler:rateLimit(60,request => request.ip),
    schema: { description:'60 fixture requests per minute per source IP.',
      body: object({ riders:int(0,500),restaurants:int(0,500),customers:int(0,500),near:coordinates,rider_capacity:int(1,20) }),
      response: { ...errors(400,429,503), 200: object({
        riders:array(object({ ...actorSchema.properties,capacity:int(1,20) })),
        restaurants:array(actorSchema), customers:array(actorSchema)
      }) }
    }
  },async request => actorCredentials(await seedActors(db,request.body),request.body.rider_capacity,sign));

  app.post<{ Body:CreateOrder; Headers:{ 'idempotency-key': string } }>('/api/orders',{
    preHandler:signedIn('customer'), schema:{ security:bearer,
      headers: { ...object({ 'idempotency-key':nonBlankText(200) }), additionalProperties:true },
      body:object({ restaurant_id:uuid,delivery:coordinates,items:{
        type:'array',minItems:1,maxItems:50,items:object({ sku:nonBlankText(100),quantity:int(1,100) })
      } }), summary:'Create an order or replay its original snapshot',
      response:{ ...errors(400,401,403,409,503),201:responses.order }
    }
  },async (request,reply) => reply.code(201).send(await createOrder(db,request.user.sub,request.headers['idempotency-key'],request.body)));

  app.get<{ Params:{ id:string } }>('/api/orders/:id',{
    preHandler:signedIn(),schema:{ security:bearer,params:idParam,summary:'Read the current order',
      response:{ ...readErrors,200:responses.order } }
  },async request => orderJson(await readOrder(db,request.params.id,request.user)));

  app.post<{ Params:{ id:string }; Body:{ status:Status } }>('/api/orders/:id/status',{
    preHandler:signedIn(),schema:{ security:bearer,params:idParam,body:object({ status:{ enum:statuses } }),
      summary:'Advance or cancel an order',response:{ ...writeErrors,200:responses.order } }
  },async request => changeStatus(db,request.params.id,request.user,request.body.status));

  app.post<{ Params:{ id:string }; Body:Ping }>('/api/riders/:id/location',{
    onRequest:[signedIn('rider'),actorLimit(120)],
    preValidation:async request => {
      if (request.params.id.toLowerCase() !== request.user.sub) throw missing();
      const point = request.body;
      if (!point || !Number.isFinite(point.lat) || !Number.isFinite(point.lng)
          || Math.abs(point.lat)>90 || Math.abs(point.lng)>180) {
        await flagGps(db,request.user.sub,'INVALID_COORDINATES');
      }
    },
    schema:{ security:bearer,params:idParam,
      body:object({ ...coordinates.properties,observed_at:{ type:'string',format:'date-time' } },['lat','lng']),
      description:'120 updates per minute. Optional observed_at is an ISO timestamp. Stale samples are ignored and suspect movement is flagged.',
      response:{ ...limitedReads,200:responses.location } }
  },async request => ping(db,request.user.sub,request.body,new Date()));

  app.get<{ Params:{ id:string } }>('/api/riders/:id/offers',{
    preHandler:[signedIn('rider'),actorLimit(600)],schema:{ security:bearer,params:idParam,
      description:'600 offer polls per minute per rider.',
      response:{ ...limitedReads,200:object({ offers:array(object({ offer_id:uuid,order_id:uuid })) }) } }
  },async request => {
    if (request.params.id.toLowerCase() !== request.user.sub) throw missing();
    return listOffers(request.user.sub);
  });

  app.get<{ Params:{ id:string } }>('/api/riders/:id/route',{
    preHandler:[signedIn('rider'),actorLimit(120)],schema:{ security:bearer,params:idParam,
      summary:'Accepted route with shared pickup and ordered dropoffs',
      description:'120 route requests per minute per rider. Stops are advisory and update as orders change.',
      response:{ ...limitedReads,200:object({ batched:{ type:'boolean' },stops:array({ oneOf:[
        object({ type:{ const:'pickup' },restaurant_id:uuid,order_ids:array(uuid),...coordinates.properties }),
        object({ type:{ const:'dropoff' },order_id:uuid,...coordinates.properties })
      ] }) }) } }
  },async request => {
    if (request.params.id.toLowerCase() !== request.user.sub) throw missing();
    return riderRoute(db,request.user.sub);
  });

  app.get<{ Params:{ id:string } }>('/api/restaurants/:id/dispatch',{
    preHandler:[signedIn('restaurant'),actorLimit(60)],schema:{ security:bearer,params:idParam,
      summary:'Current pickup-area demand, supply and batching limits',
      description:'60 dispatch checks per minute per restaurant.',
      response:{ ...limitedReads,200:responses.pressure } }
  },async request => {
    if (request.params.id.toLowerCase() !== request.user.sub) throw missing();
    return dispatchPressure(db,request.user.sub,config.dispatchRadius ?? 5000);
  });

  app.post<{ Params:{ id:string; offerId:string } }>('/api/riders/:id/offers/:offerId/accept',{
    preHandler:signedIn('rider'),schema:{ security:bearer,params:object({ id:uuid,offerId:uuid }),
      summary:'Accept an offer or confirm an active assignment',
      description:'Retries succeed while assigned. HTTP 409 indicates OFFER_EXPIRED, OFFER_UNAVAILABLE (including closure) or RIDER_OFFLINE.',
      response:{ ...writeErrors,200:responses.acceptance } }
  },async request => {
    if (request.params.id.toLowerCase() !== request.user.sub) throw missing();
    return acceptOffer(db,request.user.sub,request.params.offerId);
  });

  app.get<{ Params:{ id:string } }>('/api/orders/:id/track',{
    preHandler:signedIn('customer','admin'),schema:{ security:bearer,params:idParam,
      response:{ ...readErrors,200:responses.stream } }
  },async (request,reply) => {
    const order = await readOrder(db,request.params.id,request.user);
    return tracking.subscribe(order.id,request.user,reply);
  });

  app.post<{ Body:{ order_id:string; question:string } }>('/api/support/ask',{
    preHandler:[signedIn('customer'),actorLimit(10)],schema:{
      security:bearer,body:object({ order_id:uuid,question:nonBlankText(500) }),
      description:'Questions must contain a non-whitespace character. 10 support requests per minute per customer.',
      response:{ ...limitedReads,200:responses.support } }
  },async request => askSupport(db,request.user,request.body.order_id,request.body.question.trim(),support));

  await app.register(async webhook => {
    // Only this scope consumes raw bytes. Every JSON event passes signature
    // verification before Fastify applies the same strict schema shown in /docs.
    webhook.removeAllContentTypeParsers();
    webhook.addContentTypeParser('application/json',{ parseAs:'buffer' },async (request:FastifyRequest,raw:Buffer) => {
      const signature = request.headers['x-signature'];
      return parseSignedPayment(config.paymentSecret,typeof signature==='string' ? signature : undefined,raw);
    });
    webhook.post<{ Body:Webhook }>('/api/payments/webhook',{
      schema:{ summary:'Signed mock payment event',body:paymentSchema,
        headers:{ type:'object',required:['x-signature'],properties:{
          'x-signature':{ type:'string',description:'t=<Unix seconds>,v1=<hex HMAC-SHA256 of timestamp, dot and exact raw JSON body>' }
        } },
        response:{ ...errors(400,401,404,409,415,503),200:object({ received:{ type:'boolean' } }) }
      }
    },async request => paymentWebhook(db,request.body));
  });
  return app;
}
