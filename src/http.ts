import type { FastifyInstance, FastifyRequest } from 'fastify';
import { jwtVerify, SignJWT } from 'jose';

export type Role = 'customer' | 'restaurant' | 'rider' | 'admin';
export type Actor = { sub: string; role: Role; exp: number };

declare module 'fastify' {
  interface FastifyRequest {
    user: Actor;
  }
}

export class ApiError extends Error {
  constructor(readonly statusCode: number, readonly code: string, message: string) {
    super(message);
  }
}
export function busy() { return new ApiError(503, 'DB_BUSY', 'Database is busy. Retry shortly.'); }
export function missing() { return new ApiError(404, 'NOT_FOUND', 'Resource not found'); }
export function forbidden() { return new ApiError(403, 'FORBIDDEN', 'Role cannot perform this action'); }
export function conflict(code: string, message: string) { return new ApiError(409, code, message); }
export function invalid(message: string) { return new ApiError(400, 'INVALID_INPUT', message); }

export function auth(secret: string) {
  const key = new TextEncoder().encode(secret);
  const issuer = 'tomato-live';
  const audience = 'tomato-api';
  const sign = (actor: { sub:string; role:Role }) => new SignJWT({ role:actor.role })
    .setProtectedHeader({ alg:'HS256',typ:'JWT' }).setSubject(actor.sub)
    .setIssuer(issuer).setAudience(audience).setIssuedAt().setExpirationTime('12h').sign(key);
  return { sign, signedIn: (...allowed:Role[]) => authenticate(key,issuer,audience,allowed) };
}

function authenticate(key: Uint8Array, issuer: string, audience: string, allowed: Role[]) {
  return async (request: FastifyRequest) => {
    const token = /^Bearer ([^\s]+)$/i.exec(request.headers.authorization ?? '')?.[1];
    if (!token) {
      throw new ApiError(401, 'UNAUTHORIZED', 'A valid bearer token is required');
    }
    try {
      const { payload } = await jwtVerify(token,key,{
        algorithms:['HS256'],issuer,audience,requiredClaims:['sub','role','exp','iss','aud']
      });
      const { sub,role,exp } = payload;
      if (!sub || !uuidPattern.test(sub) || typeof exp !== 'number' || !Number.isInteger(exp)
          || !roles.includes(role as Role)) throw new Error('Invalid claims');
      request.user = { sub:sub.toLowerCase(),role:role as Role,exp };
    } catch {
      throw new ApiError(401, 'UNAUTHORIZED', 'A valid bearer token is required');
    }
    if (allowed.length && !allowed.includes(request.user.role)) throw forbidden();
  };
}

const roles: Role[] = ['customer', 'restaurant', 'rider', 'admin'];
const uuidPattern = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i;
export const uuid = { type: 'string', pattern: uuidPattern.source.replace(/a-f/g, 'a-fA-F') } as const;
export function object<P extends Record<string,unknown>>(properties: P, required = Object.keys(properties)) {
  return { type: 'object' as const, properties, required, additionalProperties: false };
}
export const idParam = object({ id: uuid });
export const coordinates = object({
  lat: { type: 'number' as const, minimum: -90, maximum: 90 },
  lng: { type: 'number' as const, minimum: -180, maximum: 180 }
});
export const bearer = [{ bearerAuth: [] }];
export const text = (minLength: number, maxLength: number) => ({ type: 'string', minLength, maxLength });
export const int = (minimum: number, maximum: number) => ({ type: 'integer', minimum, maximum });

export function installErrors(app: FastifyInstance) {
  app.setNotFoundHandler(() => { throw missing(); });
  app.setErrorHandler((error, request, reply) => {
    const failure = error as { statusCode?: number; validation?: unknown };
    if (error instanceof Error && (error.message==='timeout exceeded when trying to connect'
        || (error as NodeJS.ErrnoException).code==='53300')) {
      request.log.warn({ err:error },'Database pool busy');
      error = busy();
    }
    if (error instanceof ApiError && error.code==='DB_BUSY') reply.header('Retry-After','1');
    const status = error instanceof ApiError ? error.statusCode :
      failure.statusCode && failure.statusCode < 500 ? failure.statusCode : 500;
    const code = error instanceof ApiError ? error.code : failure.validation ? 'VALIDATION_ERROR'
      : status === 500 ? 'INTERNAL_ERROR' : 'INVALID_REQUEST';
    const message = status === 500 ? 'Unexpected server error' : (error as Error).message;
    if (status === 500) request.log.error({ err: error }, 'Request failed');
    reply.status(status).send({ error: { code, message, request_id: request.id } });
  });
}
