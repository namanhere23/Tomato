import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer } from 'node:http2';
import { test } from 'node:test';
import { streamRequest } from '../scripts/transport.js';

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
