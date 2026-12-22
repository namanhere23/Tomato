import { randomUUID } from 'node:crypto';
import { buildApi } from './api.js';
import { actorCredentials, seedActors } from './actors.js';
import { openDb, migrate } from './db.js';
import { runWorker } from './dispatch.js';
import { auth } from './http.js';

function required(name: string) {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
}
function number(name: string, fallback: number) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isFinite(value) || value <= 0) throw new Error(`${name} must be positive`);
  return value;
}

const mode = process.argv[2] ?? 'api';
const db = openDb(required('DATABASE_URL'));
db.on('error',error => console.error('Idle database connection failed',error));
try {
  if (mode === 'migrate') await migrate(db);
  else if (mode === 'worker') {
    const stop = new AbortController();
    process.once('SIGINT',() => stop.abort());
    process.once('SIGTERM',() => stop.abort());
    await runWorker(db,{ radius:number('DISPATCH_RADIUS_METERS',5000),signal:stop.signal });
  } else if (mode === 'api' || mode === 'actors') {
    const jwtSecret = required('JWT_SECRET');
    if (jwtSecret.length < 32) throw new Error('JWT_SECRET must be at least 32 characters');
    const app = await buildApi(db,{
      jwtSecret,paymentSecret:required('PAYMENT_WEBHOOK_SECRET'),
      evalHooks:process.env.ENABLE_EVAL_HOOKS === 'true',logger:mode === 'api',
      support:{ apiKey:process.env.META_API_KEY,model:process.env.META_MODEL ?? 'muse-spark-1.3',
        speed:number('ETA_CITY_SPEED_MPS',7),roadFactor:number('ETA_ROAD_FACTOR',1.25) }
    });
    if (mode === 'actors') {
      // Operator-only command for deployments that keep the evaluator route disabled.
      const id = randomUUID();
      await db.query("INSERT INTO actors(id,role) VALUES ($1,'admin')",[id]);
      const actors = await seedActors(db,{ riders:1,restaurants:1,customers:1,
        near:{ lat:12.9716,lng:77.5946 },rider_capacity:2 });
      const { sign } = auth(jwtSecret);
      console.log(JSON.stringify({ admin:{ id,token:await sign({ sub:id,role:'admin' }) },
        ...await actorCredentials(actors,2,sign) },null,2));
      await app.close();
    } else {
      await app.listen({ port:number('PORT',3000),host:process.env.HOST ?? '0.0.0.0' });
      await new Promise<void>((resolve,reject) => {
        const close = () => { void app.close().then(resolve,reject); };
        process.once('SIGINT',close);
        process.once('SIGTERM',close);
      });
    }
  } else throw new Error(`Unknown command: ${mode}`);
} finally { await db.end(); }
