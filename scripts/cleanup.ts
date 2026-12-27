import { parseArgs } from 'node:util';
import { required } from '../src/config.js';
import { openDb } from '../src/db.js';
import { cleanup,finishPickups } from '../src/simulation-cleanup.js';

const {values}=parseArgs({options:{
  run:{type:'string'},restaurant:{type:'string'},customer:{type:'string'},apply:{type:'boolean'},
  'finish-pickups':{type:'boolean'}
}});
if (process.env.ENABLE_EVAL_HOOKS!=='true') throw Error('Cleanup is only for an isolated evaluator database');
const db=openDb(required('DATABASE_URL'));
try {
  if (values['finish-pickups']) {
    if (!values.run || values.restaurant || values.customer) throw Error('Use --finish-pickups with --run only');
    console.log(await finishPickups(db,values.run,values.apply));
  } else {
    const report=await cleanup(db,values);
    console.table(report.groups);
    console.log({dry_run:report.dry_run,eligible:report.eligible,cancelled:report.cancelled});
  }
  if (values.run) {
    const result=await db.query(`
      SELECT o.status,count(*)::int AS orders,
        count(*) FILTER (WHERE EXISTS (SELECT FROM rider_incidents i WHERE i.order_id=o.id AND i.resolved_at IS NULL))::int AS open_incidents
      FROM order_requests q JOIN orders o ON q.customer_id=o.customer_id AND q.response->>'id'=o.id::text
      WHERE q.key ~ ('^tomato-sim(-burst)?:' || $1 || ':[0-9]{1,3}$')
      GROUP BY o.status ORDER BY o.status`,[values.run]);
    if (!result.rowCount) console.warn('No orders found for this run. Check the database and run ID.');
    else console.table(result.rows);
  }
} finally {await db.end()}
