import assert from 'node:assert/strict';
import { test } from 'node:test';
import Fastify from 'fastify';
import { installErrors } from '../src/http.js';
import { rateLimit } from '../src/rate-limit.js';

test('rate limit refills one token at a time and uses the connection IP',async () => {
  let clock = 0;
  const app = Fastify();
  installErrors(app);
  app.get('/',{ preHandler:rateLimit(2,request=>request.ip,()=>clock) },async () => ({ ok:true }));
  const visit = (remoteAddress='127.0.0.1') => app.inject({ url:'/',remoteAddress,
    headers:{ 'x-forwarded-for':`192.0.2.${clock%255}` } });
  try {
    assert.equal((await visit()).headers['x-ratelimit-remaining'],'1');
    assert.equal((await visit()).headers['x-ratelimit-remaining'],'0');
    assert.equal((await visit()).headers['retry-after'],'30');
    assert.equal((await visit('127.0.0.2')).statusCode,200);
    clock = 29999;
    assert.equal((await visit()).statusCode,429);
    clock++;
    assert.equal((await visit()).statusCode,200);
    assert.equal((await visit()).statusCode,429);
    clock += 60000;
    assert.equal((await visit()).headers['x-ratelimit-remaining'],'1');
  } finally { await app.close(); }
});
