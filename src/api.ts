import Fastify from 'fastify';
import swagger from '@fastify/swagger';
import swaggerUi from '@fastify/swagger-ui';
import type { Pool } from 'pg';
import { actorCredentials, seedActors, type ActorSeed, type Point } from './actors.js';
import { acceptOffer, listOffers, ping } from './dispatch.js';
import { auth, bearer, coordinates, idParam, installErrors, int, missing, object, text, uuid } from './http.js';
import { changeStatus, createOrder, orderJson, readOrder, statuses, type CreateOrder, type Status } from './orders.js';
import { paymentWebhook } from './payments.js';
import { askSupport, type SupportOpts } from './support.js';
import { trackingGateway } from './tracking.js';

export type ApiConfig = {
  jwtSecret: string; paymentSecret: string; evalHooks: boolean; logger?: boolean;
  trackingInterval?: number; support: SupportOpts;
};
const actorSchema = object({ id: uuid, token: text(1,4096) });
const paymentSchema = object({
  id: text(1,200), type: { const: 'payment.succeeded' },
  data: object({ order_id: uuid, amount: int(1,2147483647) })
});
const array = (items: unknown) => ({ type: 'array', items });

export async function buildApi(db: Pool, config: ApiConfig) {
  const app = Fastify({ logger: config.logger ?? false, bodyLimit: 65536,
    ajv: { customOptions: { removeAdditional: false, coerceTypes: false } } });
  installErrors(app);
  await app.register(swagger,{
    openapi: { info: { title: 'Tomato Live', version: '1.0.0' }, components: {
      securitySchemes: { bearerAuth: { type:'http',scheme:'bearer',bearerFormat:'JWT' } }
    } }
  });
  await app.register(swaggerUi,{ routePrefix:'/docs' });
  const { sign,signedIn } = auth(config.jwtSecret);
  const tracking = trackingGateway(db,{ interval:config.trackingInterval ?? 1000,
    speed:config.support.speed,roadFactor:config.support.roadFactor,
    onError:err => app.log.error({ err },'Tracking poll failed') });
  app.addHook('preClose',async () => tracking.close());

  app.get('/healthz',{ schema:{ summary:'Database readiness' } }, async () => {
    await db.query('SELECT 1 FROM schema_migrations WHERE version=1');
    return { ok:true };
  });

  if (config.evalHooks) app.post<{ Body: ActorSeed }>('/api/eval/actors',{
    schema: {
      body: object({ riders:int(0,500),restaurants:int(0,500),customers:int(0,500),near:coordinates,rider_capacity:int(1,20) }),
      response: { 200: object({
        riders:array(object({ ...actorSchema.properties,capacity:int(1,20) })),
        restaurants:array(actorSchema), customers:array(actorSchema)
      }) }
    }
  },async request => actorCredentials(await seedActors(db,request.body),request.body.rider_capacity,sign));

  app.post<{ Body:CreateOrder; Headers:{ 'idempotency-key': string } }>('/api/orders',{
    preHandler:signedIn('customer'), schema:{ security:bearer,
      headers: { ...object({ 'idempotency-key':text(1,200) }), additionalProperties:true },
      body:object({ restaurant_id:uuid,delivery:coordinates,items:{
        type:'array',minItems:1,maxItems:50,items:object({ sku:text(1,100),quantity:int(1,100) })
      } }), response:{ 201:{ description:'Created order snapshot',type:'object',additionalProperties:true,
        required:['id','status','total'],properties:{ id:uuid,status:{ enum:statuses },total:{ type:'integer' } } } }
    }
  },async (request,reply) => reply.code(201).send(await createOrder(db,request.user.sub,request.headers['idempotency-key'],request.body)));

  app.get<{ Params:{ id:string } }>('/api/orders/:id',{
    preHandler:signedIn(),schema:{ security:bearer,params:idParam }
  },async request => orderJson(await readOrder(db,request.params.id,request.user)));

  app.post<{ Params:{ id:string }; Body:{ status:Status } }>('/api/orders/:id/status',{
    preHandler:signedIn(),schema:{ security:bearer,params:idParam,body:object({ status:{ enum:statuses } }) }
  },async request => changeStatus(db,request.params.id,request.user,request.body.status));

  app.post<{ Params:{ id:string }; Body:Point }>('/api/riders/:id/location',{
    preHandler:signedIn('rider'),schema:{ security:bearer,params:idParam,body:coordinates }
  },async request => {
    if (request.params.id.toLowerCase() !== request.user.sub) throw missing();
    await ping(db,request.user.sub,request.body,new Date());
    return { ok:true };
  });

  app.get<{ Params:{ id:string } }>('/api/riders/:id/offers',{
    preHandler:signedIn('rider'),schema:{ security:bearer,params:idParam,
      response:{ 200:object({ offers:array(object({ offer_id:uuid,order_id:uuid })) }) } }
  },async request => {
    if (request.params.id.toLowerCase() !== request.user.sub) throw missing();
    return listOffers(db,request.user.sub);
  });

  app.post<{ Params:{ id:string; offerId:string } }>('/api/riders/:id/offers/:offerId/accept',{
    preHandler:signedIn('rider'),schema:{ security:bearer,params:object({ id:uuid,offerId:uuid }) }
  },async request => {
    if (request.params.id.toLowerCase() !== request.user.sub) throw missing();
    return acceptOffer(db,request.user.sub,request.params.offerId);
  });

  app.get<{ Params:{ id:string } }>('/api/orders/:id/track',{
    preHandler:signedIn('customer','admin'),schema:{ security:bearer,params:idParam,
      response:{ 200:{ description:'Server-sent tracking snapshots',content:{ 'text/event-stream':{ schema:{ type:'string' } } } } } }
  },async (request,reply) => {
    const order = await readOrder(db,request.params.id,request.user);
    await tracking.subscribe(order.id,request.user,reply);
  });

  app.post<{ Body:{ order_id:string; question:string } }>('/api/support/ask',{
    preHandler:signedIn('customer'),schema:{ security:bearer,body:object({ order_id:uuid,question:text(1,500) }) }
  },async request => askSupport(db,request.user,request.body.order_id,request.body.question,config.support));

  await app.register(async webhook => {
    webhook.removeContentTypeParser('application/json');
    webhook.addContentTypeParser('application/json',{ parseAs:'buffer' },(_request,raw,done) => done(null,raw));
    webhook.post<{ Body:Buffer; Headers:{ 'x-signature'?:string } }>('/api/payments/webhook',{
      schema:{ summary:'Signed mock payment event',body:paymentSchema,
        headers:{ type:'object',properties:{ 'x-signature':{ type:'string' } } } },
      // Preserve the unparsed JSON for signature verification, followed by validation in paymentWebhook.
      validatorCompiler: () => () => true
    },async request => paymentWebhook(db,config.paymentSecret,request.headers['x-signature'],request.body ?? Buffer.alloc(0)));
  });
  return app;
}
