import { once } from 'node:events';
import { connect, type ClientHttp2Session } from 'node:http2';
import { isIP } from 'node:net';
import { Readable } from 'node:stream';
import { connect as tlsConnect } from 'node:tls';
import type { ClientTransport } from './client.js';

// Each request gets its own HTTP/2 stream. No automatic retries of writes.
export function streamRequest(session: ClientHttp2Session, url: string, init: RequestInit): Promise<Response> {
  return new Promise((resolve,reject) => {
    const { pathname,search } = new URL(url);
    const stream = session.request({
      ...Object.fromEntries(new Headers(init.headers)),
      ...(typeof init.body === 'string' ? { 'content-length':Buffer.byteLength(init.body) } : {}),
      ':method':init.method ?? 'GET', ':path':pathname+search
    },{ signal:init.signal ?? undefined, endStream:init.body == null });
    stream.once('error',reject);
    const closed = () => reject(new Error(`HTTP/2 stream closed early (reset code ${stream.rstCode})`));
    stream.once('close',closed);
    stream.once('response',headers => {
      const status = headers[':status'];
      if (headers['content-type']?.startsWith('text/event-stream')) {
        stream.off('close',closed);
        resolve(new Response(Readable.toWeb(stream) as ReadableStream<Uint8Array>,{ status }));
        return;
      }
      let body = '';
      stream.setEncoding('utf8');
      stream.on('data',chunk => { body += chunk; });
      stream.once('end',() => {
        stream.off('close',closed);
        resolve(new Response(body || null,{ status }));
      });
    });
    if (init.body != null) stream.end(init.body);
  });
}

export async function remoteTransport(base: string): Promise<ClientTransport & { close():void }> {
  const origin = new URL(base);
  const fallback = { close() {} }; // Use the client's regular fetch on HTTP/1.1.
  if (origin.protocol !== 'https:') return fallback;
  const host = origin.hostname.replace(/^\[|\]$/g,'');
  const socket = tlsConnect({
    host,port:Number(origin.port || 443),servername:isIP(host) ? undefined : host,
    ALPNProtocols:['h2','http/1.1']
  });
  try {
    await once(socket,'secureConnect',{ signal:AbortSignal.timeout(10000) });
  } catch (error) {
    socket.destroy();
    throw error;
  }
  if (socket.alpnProtocol !== 'h2') {
    socket.destroy();
    return fallback;
  }

  // Reuse the resolved endpoint for this run, preserving the original TLS server name.
  const address = socket.remoteAddress!;
  return multiplex(connect(origin,{ createConnection:() => socket }),() => connect(origin,{
    createConnection:() => tlsConnect({
      host:address,port:Number(origin.port || 443),servername:isIP(host) ? undefined : host,
      ALPNProtocols:['h2']
    })
  }));
}

// Isolate long-lived SSE and high-frequency rider traffic from order lifecycle writes.
export function multiplex(initial:ClientHttp2Session, open:()=>ClientHttp2Session) {
  const sessions = new Set<ClientHttp2Session>();
  function register(session:ClientHttp2Session) {
    sessions.add(session);
    session.once('close',() => sessions.delete(session));
    session.on('error',error => console.error('HTTP/2 connection failed',error.message));
    return session;
  }
  function channel(current?:ClientHttp2Session) {
    return (url:string,init:RequestInit) => {
      if (!current || current.closed || current.destroyed) current = register(open());
      return streamRequest(current,url,init);
    };
  }
  const lifecycle = channel(register(initial));
  const polls = channel();
  const locations = channel();
  return {
    request(url:string,init:RequestInit) {
      if (url.endsWith('/offers')) return polls(url,init);
      if (url.endsWith('/location')) return locations(url,init);
      return lifecycle(url,init);
    },
    track:channel(),
    close() { for (const session of sessions) session.destroy(); }
  };
}
