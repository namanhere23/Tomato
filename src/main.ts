import { randomUUID } from 'node:crypto';
import { buildApi } from './api.js';
import { actorCredentials, seedActors } from './actors.js';
import { apiAddress, apiConfig, positiveNumber, required } from './config.js';
import { openDb, migrate } from './db.js';
import { runWorker } from './dispatch.js';
import { auth } from './http.js';

const mode = process.argv[2] ?? 'api';
const db = openDb(required('DATABASE_URL'));
db.on('error',error => console.error('Idle database connection failed',error));
try {
  if (mode === 'migrate') await migrate(db);
  else if (mode === 'worker') {
    const stop = new AbortController();
    process.once('SIGINT',() => stop.abort());
    process.once('SIGTERM',() => stop.abort());
    const graceSeconds = Number(process.env.REASSIGN_GRACE_SECONDS ?? 30);
    if (!Number.isInteger(graceSeconds) || graceSeconds<0 || graceSeconds>86400) throw new Error('Invalid REASSIGN_GRACE_SECONDS');
    await runWorker(db,{ graceSeconds,radius:positiveNumber('DISPATCH_RADIUS_METERS',5000),signal:stop.signal });
  } else if (mode === 'admin-token') {
    const secret = required('JWT_SECRET');
    if (secret.length < 32) throw new Error('JWT_SECRET must be at least 32 characters');
    const id = randomUUID();
    await db.query("INSERT INTO actors(id,role) VALUES ($1,'admin')",[id]);
    console.log(await auth(secret).sign({ sub:id,role:'admin' }));
  } else if (mode === 'api' || mode === 'actors') {
    const config = apiConfig(mode === 'api');
    const app = await buildApi(db,config);
    if (mode === 'actors') {
      // Operator-only command for deployments that keep the evaluator route disabled.
      const id = randomUUID();
      await db.query("INSERT INTO actors(id,role) VALUES ($1,'admin')",[id]);
      const actors = await seedActors(db,{ riders:1,restaurants:1,customers:1,
        near:{ lat:12.9716,lng:77.5946 },rider_capacity:2 });
      const { sign } = auth(config.jwtSecret);
      console.log(JSON.stringify({ admin:{ id,token:await sign({ sub:id,role:'admin' }) },
        ...await actorCredentials(actors,2,sign) },null,2));
      await app.close();
    } else {
      await app.listen(apiAddress());
      await new Promise<void>((resolve,reject) => {
        const close = () => { void app.close().then(resolve,reject); };
        process.once('SIGINT',close);
        process.once('SIGTERM',close);
      });
    }
  } else throw new Error(`Unknown command: ${mode}`);
} finally { await db.end(); }
