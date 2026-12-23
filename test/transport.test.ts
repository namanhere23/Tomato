import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer } from 'node:http2';
import { test } from 'node:test';
import { multiplex, streamRequest } from '../scripts/transport.js';

test('polls, locations and tracking each reuse a connection separate from status writes', { timeout:5000 }, async () => {
  const server = createServer();
  server.on('request',(request,response) => {
    response.end(String(request.socket.remotePort));
  });
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  const base = `http://127.0.0.1:${address.port}`;
  const open = () => connect(base);
  const transport = multiplex(open(),open);
  try {
    const ports = async () => Promise.all([
      transport.request(base+'/api/riders/1/offers',{}),
      transport.request(base+'/api/riders/1/location',{method:'POST'}),
      transport.track(base+'/api/orders/1/track',{}),
      transport.request(base+'/api/orders/1/status',{method:'POST'}),
      transport.request(base+'/api/riders/1/offers/2/accept',{method:'POST'})
    ].map(async result => (await result).text()));
    const first = await ports();
    assert.equal(new Set(first.slice(0,4)).size,4);
    assert.equal(first[3],first[4]);
    assert.deepEqual(await ports(),first);
  } finally {
    transport.close();
    server.close();
  }
});

test('HTTP/2 sends concurrent POSTs while the tracking stream stays open', { timeout:5000 }, async () => {
  const server = createServer();
  const writes = 32;
  const pending: (() => void)[] = [];
  let finishTracking: () => void;
  server.on('request',(request,response) => {
    if (request.url === '/track') {
      response.writeHead(200,{ 'content-type':'text/event-stream; charset=utf-8' });
      response.write('data: ready\n\n');
      finishTracking = () => response.end('data: delivered\n\n');
      return;
    }
    assert.equal(request.method,'POST');
    let body = '';
    request.setEncoding('utf8');
    request.on('data',chunk => { body += chunk; });
    request.on('end',() => {
      assert.equal(Number(request.headers['content-length']),Buffer.byteLength(body));
      pending.push(() => {
        response.writeHead(201,{ 'content-type':'application/json' });
        response.end(body);
      });
      // A serial client cannot reach this barrier.
      if (pending.length === writes) {
        for (const send of pending) send();
        finishTracking();
      }
    });
  });
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  const base = `http://127.0.0.1:${address.port}`;
  const session = connect(base);
  try {
    const response = await streamRequest(session,base+'/track',{});
    const reader = response.body!.getReader();
    const decoder = new TextDecoder();
    assert.equal(decoder.decode((await reader.read()).value),'data: ready\n\n');
    await Promise.all(Array.from({ length:writes },async (_,id) => {
      const data = { id,item:'🍅' };
      const result = await streamRequest(session,base+'/orders',{
        method:'POST',body:JSON.stringify(data),signal:AbortSignal.timeout(3000)
      });
      assert.equal(result.status,201);
      assert.deepEqual(await result.json(),data);
    }));
    assert.equal(decoder.decode((await reader.read()).value),'data: delivered\n\n');
    assert.ok((await reader.read()).done);
  } finally {
    session.destroy();
    server.close();
  }
});
