import Fastify from 'fastify';
import { apiServerOptions, registerApi } from './api.js';
import { apiAddress, apiConfig, required } from './config.js';
import { openDb } from './db.js';

const config = apiConfig(true);
const db = openDb(required('DATABASE_URL'));
const app = Fastify({ ...apiServerOptions,logger:true });
db.on('error',error => app.log.error({ err:error },'Idle database connection failed'));
app.addHook('onClose',async () => { await db.end(); });
await registerApi(app,db,config);
await app.listen(apiAddress());
