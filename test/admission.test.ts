import assert from 'node:assert/strict';
import { request } from 'node:http';
import { once } from 'node:events';
import { test } from 'node:test';
import Fastify from 'fastify';
import type { Pool } from 'pg';
import { databaseAdmission } from '../src/admission.js';
import { offerInbox } from '../src/dispatch.js';
import { installErrors } from '../src/http.js';

test('a slow upload cannot reserve the last database slot',async()=>{
  const app=Fastify();
  installErrors(app);
  databaseAdmission(app,1,1,250);
  let seen!:()=>void;
  const started=new Promise<void>(resolve=>{seen=resolve;});
  app.post('/api/upload',{onRequest:async()=>seen()},async()=>({ok:true}));
  app.get('/api/probe',async()=>({ok:true}));
  const base=await app.listen({port:0,host:'127.0.0.1'});
  const upload=request(base+'/api/upload',{method:'POST',headers:{'content-type':'application/json'}});
  upload.on('error',()=>{});
  try {
    upload.write('{');
    await started;
    assert.equal((await app.inject('/api/probe')).statusCode,200);
  } finally {
    upload.destroy();
    await app.close();
  }
});

test('disconnecting before a response releases the slot even if no send hook runs',async()=>{
  const app=Fastify();
  installErrors(app);
  databaseAdmission(app,1,1,250);
  let seen!:()=>void;
  const started=new Promise<void>(resolve=>{seen=resolve;});
  app.get('/api/stream',async(_request,reply)=>{
    reply.hijack();
    reply.raw.write('open');
    seen();
  });
  app.get('/api/probe',async()=>({ok:true}));
  const base=await app.listen({port:0,host:'127.0.0.1'});
  const stream=request(base+'/api/stream');
  stream.on('error',()=>{});
  try {
    stream.end();
    await started;
    const closed=once(stream,'close').catch(()=>{});
    stream.destroy();
    await closed;
    assert.equal((await app.inject('/api/probe')).statusCode,200);
  } finally {
    stream.destroy();
    await app.close();
  }
});

test('one batch serves multiple riders without leaking or caching offers',async()=>{
  let calls=0;
  const inbox=offerInbox({query:async()=>{
    calls++;
    return { rows:calls===1?[{rider_id:'one',offer_id:'x',order_id:'a'}]:[] };
  }} as unknown as Pool);
  const [one,two,again]=await Promise.all([inbox('one'),inbox('two'),inbox('one')]);
  assert.equal(calls,1);
  assert.deepEqual(one,{offers:[{offer_id:'x',order_id:'a'}]});
  assert.deepEqual(again,one);
  assert.deepEqual(two,{offers:[]});
  assert.deepEqual(await inbox('one'),{offers:[]});
  assert.equal(calls,2);
});

test('admission bounds work, returns Retry-After and releases capacity on errors',async()=>{
  const app=Fastify();
  installErrors(app);
  databaseAdmission(app,1,1,2000);
  let begin!:()=>void, release!:()=>void;
  const started=new Promise<void>(resolve=>{begin=resolve;});
  const hold=new Promise<void>(resolve=>{release=resolve;});
  app.get('/api/hold',async()=>{begin();await hold;throw new Error('test failure');});
  app.get('/api/probe',async()=>({ok:true}));
  try {
    const active=app.inject('/api/hold').then(r=>r.statusCode);
    await started;
    const queued=app.inject('/api/probe').then(r=>r.statusCode);
    await new Promise<void>(resolve=>setImmediate(resolve));
    const full=await app.inject('/api/probe');
    assert.equal(full.statusCode,503);
    assert.equal(full.headers['retry-after'],'1');
    assert.equal(full.json().error.code,'DB_BUSY');
    release();
    assert.equal(await active,500);
    assert.equal(await queued,200);
    assert.equal((await app.inject('/api/probe')).statusCode,200);
  } finally {release();await app.close();}
});
