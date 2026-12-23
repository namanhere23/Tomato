import { parseArgs } from 'node:util';
import { required } from '../src/config.js';
import { openDb } from '../src/db.js';
import { cleanup } from '../src/simulation-cleanup.js';

const {values}=parseArgs({options:{
  run:{type:'string'},restaurant:{type:'string'},customer:{type:'string'},apply:{type:'boolean'}
}});
if (process.env.ENABLE_EVAL_HOOKS!=='true') throw Error('Cleanup is only for an isolated evaluator database');
const db=openDb(required('DATABASE_URL'));
try {
  const report=await cleanup(db,values);
  console.table(report.groups);
  console.log({dry_run:report.dry_run,eligible:report.eligible,cancelled:report.cancelled});
} finally {await db.end()}
