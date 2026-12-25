import type { Pool } from 'pg';
import type { Actor } from './http.js';
import { predictions } from './delay.js';
import { readOrder } from './orders.js';
import { readTracking, snapshot } from './tracking.js';

export type SupportOpts = {
  targetMinutes?:number;
  onUsage?:(tokens:number)=>void; onDecision?:(usedModel:boolean)=>void;
  apiKey?: string; model: string; speed: number; roadFactor: number; request?: typeof fetch;
};

type Intent = 'where' | 'late' | 'both';
type TrackingRow = Awaited<ReturnType<typeof readTracking>>[number];

// Keep both parts of a compound question, even when the model picks only one.
// If intent is unclear, include the grounded explanation alongside progress.
function answerIntent(question:string, selected?:Intent):Intent {
  const progress = /\b(where|status|location|track(?:ing)?|eta|when|progress|updates?)\b/i.test(question);
  const delay = /\b(why|late|delay(?:ed|s)?|overdue|wait(?:ing)?|stuck|long|forever|behind schedule)\b/i.test(question)
    || /\b(hold[ -]?up|holding (?:it |things )?up|by now|been ages|still hasn['’]t|keeping .+ from arriving)\b/i.test(question);
  if (selected === 'both' || (progress && delay)) return 'both';
  if (delay) return selected === 'where' ? 'both' : 'late';
  if (progress) return selected === 'late' ? 'both' : 'where';
  return selected ?? 'both';
}

function delayReason(row: TrackingRow):keyof typeof explanations {
  if (row.status === 'PLACED') {
    return row.payment_status === 'PENDING' ? 'PAYMENT_PENDING' : 'RESTAURANT_CONFIRMATION_PENDING';
  }
  if (row.status === 'ACCEPTED') return 'RESTAURANT_PREPARING';
  if (row.status === 'READY' && !row.rider_id) return row.pending ? 'RIDER_OFFER_PENDING' : 'AWAITING_RIDER';
  if (row.rider_id && row.stale && (row.status === 'READY' || row.status === 'PICKED_UP')) {
    return 'RIDER_LOCATION_STALE';
  }
  return 'UNKNOWN';
}

const explanations = {
  PAYMENT_PENDING: 'Payment has not succeeded yet.',
  RESTAURANT_CONFIRMATION_PENDING: 'The restaurant has not accepted the order yet.',
  RESTAURANT_PREPARING: 'The restaurant has accepted the order and has not marked it ready.',
  RIDER_OFFER_PENDING: 'A rider offer is awaiting a response.',
  AWAITING_RIDER: 'The order is ready and is waiting for a rider assignment.',
  RIDER_LOCATION_STALE: 'A fresh rider location is unavailable.',
  UNKNOWN: 'The current order data does not establish a delay reason.'
};

async function getOrderFacts(db: Pool, orderId: string, options: SupportOpts) {
  const [row] = await readTracking(db,[orderId]);
  const value = snapshot(row,options.speed,options.roadFactor);
  const reason = delayReason(row);
  const [forecast] = await predictions(db,[row],options);
  const facts = {
    delay_risk:forecast.delay_risk, estimated_delay_minutes:forecast.estimated_delay_minutes,
    status:row.status, attempts:row.attempts, pending:row.pending, stale:value.stale,
    ready_at:row.ready_at, assignment:value.assignment, eta_seconds:value.eta_seconds, delay_reason:reason
  };
  return { value, reason, facts, forecast };
}

const orderTool = {
  type:'function', name:'get_order_facts', strict:true,
  description:'Read the current status, assignment, delivery estimate and delay evidence for the authorized order.',
  parameters:{ type:'object',properties:{},required:[],additionalProperties:false }
};

type ModelItem = {
  type:string;
  phase?:string;
  name?:string;
  call_id?:string;
  arguments?:string;
  content?:{ type:string; text?:string }[];
};

async function modelIntent(question: string, options: SupportOpts, lookup: () => ReturnType<typeof getOrderFacts>):Promise<Intent | undefined> {
  if (!options.apiKey) return;
  // One deadline bounds both the tool request and the response using its result.
  const signal = AbortSignal.timeout(20000);
  const request = async (body:object):Promise<ModelItem[]> => {
    const response = await (options.request ?? fetch)('https://api.meta.ai/v1/responses', {
      method:'POST', signal,
      headers:{ Authorization:`Bearer ${options.apiKey}`, 'Content-Type':'application/json' },
      body:JSON.stringify({ model:options.model,store:false,reasoning:{ effort:'minimal' }, ...body })
    });
    if (!response.ok) throw new Error('Support provider request failed');
    const data = await response.json() as { output:ModelItem[]; usage?:{ total_tokens?:number } };
    const tokens = data.usage?.total_tokens;
    if (typeof tokens==='number' && Number.isSafeInteger(tokens) && tokens>=0) options.onUsage?.(tokens);
    return data.output;
  };

  try {
    const input = [{ role:'user', content:[{ type:'input_text',text:question }] }];
    const output = await request({
      input, tools:[orderTool], parallel_tool_calls:false, tool_choice:'auto',
      include:['reasoning.encrypted_content'],
      instructions:'Call get_order_facts once before answering a question about the order. The server has already selected the authorized order.'
    });
    const calls = output.filter(item => item.type === 'function_call');
    const [call] = calls;
    if (calls.length !== 1 || call.name !== orderTool.name || !call.call_id || !call.arguments) return;
    const args = JSON.parse(call.arguments);
    if (!args || typeof args !== 'object' || Array.isArray(args) || Object.keys(args).length) return;

    // The server binds the order and only sends the model non-identifying facts.
    const { facts } = await lookup();
    const result = await request({
      input:[...input,...output,{ type:'function_call_output',call_id:call.call_id,output:JSON.stringify(facts) }],
      instructions:'Use the tool evidence to select a response template. Return exactly where for progress or location, late for delay explanations, or both when both are requested. The server fills in all facts.'
    });
    const intent = result.find(item => item.type === 'message' && item.phase !== 'commentary')?.content
      ?.find(part => part.type === 'output_text')?.text?.trim();
    if (intent === 'where' || intent === 'late' || intent === 'both') return intent;
  } catch {
    // A timeout or malformed provider response falls back to the authorized order lookup.
    return;
  }
}

export async function askSupport(db: Pool, actor: Actor, orderId: string, question: string, options: SupportOpts) {
  const order = await readOrder(db,orderId,actor);
  const lookup = () => getOrderFacts(db,order.id,options);
  const selected = await modelIntent(question,options,lookup);
  options.onDecision?.(selected!==undefined);
  const intent = answerIntent(question,selected);
  // The order may advance while the model is choosing a template.
  const { value,reason,facts,forecast } = await lookup();
  const labels = { PLACED:'placed', ACCEPTED:'accepted by the restaurant', READY:'ready for pickup',
    PICKED_UP:'picked up', DELIVERED:'delivered', CANCELLED:'cancelled' };
  const sentences = [`Your order is ${labels[value.status]}.`];
  if (intent !== 'late' && value.rider_id && !value.stale) {
    sentences.push(value.status === 'READY' ? 'A rider is assigned for pickup.' : 'The rider is on the delivery leg.');
  }
  // A known pending step also explains progress, even when the wording or
  // model selection misses an implied delay. Never guess a cause from the prompt.
  if (reason !== 'UNKNOWN' || intent !== 'where') sentences.push(explanations[reason]);
  if (value.eta_seconds && value.eta_seconds > 0) {
    sentences.push(`Estimated arrival is in ${Math.ceil(value.eta_seconds/60)} min.`);
  }
  if (intent!=='where' && forecast.estimated_delay_minutes && forecast.estimated_delay_minutes>0) {
    sentences.push(`The current estimate is about ${forecast.estimated_delay_minutes} min beyond the ${forecast.target_minutes}-minute target.`);
  }
  await db.query('INSERT INTO support_checks(order_id,reason,facts) VALUES ($1,$2,$3)',
    [order.id,reason,JSON.stringify(facts)]);
  const support = selected ? { source:'muse',model:options.model,tool:orderTool.name } : { source:'fallback' };
  return { answer:sentences.join(' '), delay_reason:reason, support, forecast, ...value };
}
