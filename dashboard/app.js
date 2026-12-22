'use strict';
const el = id => document.getElementById(id);
const nav = document.querySelector('nav');
const form = document.querySelector('form');
const submit = form.querySelector('button');
let token = '', data, timer, pending;
const short = id => id ? id.slice(0,8) : '—';
const title = value => value.charAt(0)+value.slice(1).toLowerCase().replaceAll('_',' ');
const seconds = value => value == null ? '—' : value.toFixed(2)+' s';
const percent = value => value == null ? '—' : Math.round(value*100)+'%';
const clock = value => new Date(value).toLocaleTimeString();
function node(tag,text,style) {
  const element = document.createElement(tag);
  if (text!=null) element.textContent=text;
  if (style) element.className=style;
  return element;
}
function pill(text,style) { return node('span',text,'pill '+style); }
function setPill(id,text,style) {
  el(id).textContent=text;
  el(id).className='pill '+style;
}
function table(id,rows,empty) {
  const labels=Array.from(el(id).closest('table').querySelectorAll('th'),cell=>cell.textContent);
  el(id).replaceChildren(...rows.map(values=>{
    const tr=node('tr');
    for (const [index,value] of values.entries()) {
      const td=node('td');
      td.dataset.label=labels[index];
      td.append(value);
      tr.append(td);
    }
    return tr;
  }));
  if (!rows.length) {
    const td=node('td',empty,'empty');
    td.colSpan=7;
    const tr=node('tr');
    tr.append(td);
    el(id).append(tr);
  }
}
function identity(id) {
  const span=node('span',short(id));
  if (id) span.title=id;
  return span;
}
function renderTables() {
  if (!data) return;
  const ranks={HIGH:3,MEDIUM:2,LOW:1,NONE:0};
  const risks=data.risks.filter(r=>!el('filter').value || el('filter').value===title(r.delay_risk))
    .sort((a,b)=>ranks[b.delay_risk]-ranks[a.delay_risk] || b.age_seconds-a.age_seconds);
  table('orders',risks.map(r=>[
    identity(r.order_id),title(r.status),pill(title(r.delay_risk),ranks[r.delay_risk]===3?'bad':ranks[r.delay_risk]===2?'warn':'good'),
    Math.floor(r.age_seconds/60)+' min',r.estimated_delay_minutes==null?'Unknown':r.estimated_delay_minutes+' min',
    title(r.reason),title(r.recommended_action)
  ]),'No matching orders');
  el('risknote').textContent='Showing '+risks.length+' of '+data.risks.length+' monitored orders. Up to 100 least recently updated active orders are monitored.';
  const filter=el('category').value;
  const alerts=data.incidents.filter(i=>!filter || (filter==='open' && !i.resolved_at) || (filter==='history' && i.resolved_at))
    .map(i=>[identity(i.rider_id),title(i.kind),identity(i.order_id),i.resolved_at?'Closed':'Rider offline',
      clock(i.created_at),i.resolved_at?pill('Resolved','good'):pill('Contact rider','bad')]);
  if (!filter || filter==='gps') for (const f of data.flags) {
    alerts.push([identity(f.rider_id),title(f.kind),'—',f.occurrences+(f.occurrences===1?' flag':' flags')+(f.distance_m==null?'':' · '+f.distance_m+' m'),
      clock(f.last_seen),pill('Review GPS','warn')]);
  }
  table('alerts',alerts,'No matching incidents');
}
const icons=[
  'M4 7h16v14H4z M8 9V6a4 4 0 0 1 8 0v3',
  'M3 12a9 9 0 1 0 18 0 9 9 0 1 0-18 0 M8 12l3 3 5-6',
  'M7 7a4 4 0 1 0 8 0 4 4 0 1 0-8 0 M3 21v-2a5 5 0 0 1 5-5h6a5 5 0 0 1 5 5v2',
  'M3 12a9 9 0 1 0 18 0 9 9 0 1 0-18 0 M12 7v5l4 2'
];
function render() {
  const s=data.stats;
  el('time').textContent='Updated '+clock(data.as_of);
  setPill('worker',s.worker_up?'Worker live':'Check worker',s.worker_up?'good':'bad');
  el('cards').replaceChildren(...[
    ['Active orders',s.active_orders,s.queue_depth+' in dispatch'],
    ['Delivered',s.delivered_24h,'Past 24 hours'],
    ['Available riders',s.available_riders,s.online_riders+' online'],
    ['Avg. assignment',seconds(s.assignment_mean_seconds),'P95 · '+seconds(s.assignment_p95_seconds)]
  ].map(([label,val,note],i)=>{
    const card=node('article',null,'card');
    const svg=document.createElementNS('http://www.w3.org/2000/svg','svg');
    svg.setAttribute('viewBox','0 0 24 24');
    const path=document.createElementNS(svg.namespaceURI,'path');
    for (const [k,v] of Object.entries({d:icons[i],stroke:'currentColor','stroke-width':1.9,fill:'none','stroke-linecap':'round','stroke-linejoin':'round'})) path.setAttribute(k,v);
    svg.append(path);
    card.append(node('h3',label),node('b',String(val)),node('small',note),svg);
    return card;
  }));
  el('health').replaceChildren(...[
    ['Assignment success · 24h',percent(s.dispatch_success_ratio)],
    ['Rider utilization',percent(s.rider_utilization_ratio)],
    ['Batched riders',s.batched_riders],
    ['Requeued · 24h',s.requeued_24h],
    ['Open escalations',s.escalations],
    ['High risk in view',data.risks.filter(r=>r.delay_risk==='HIGH').length]
  ].map(([label,value])=>{
    const line=node('div',label,'line');
    line.append(node('strong',String(value)));
    return line;
  }));
  el('surges').textContent=data.areas.filter(a=>a.surge).length+' in surge';
  el('areas').replaceChildren(...data.areas.map(a=>{
    const button=node('button',short(a.id)+' · '+a.waiting_orders+' waiting');
    button.append(pill(a.surge?'Surge':'Normal',a.surge?'warn':'good'));
    button.onclick=()=>{ center={lat:a.lat,lng:a.lng}; scale=canvas.clientHeight/(2.5*a.radius_m); draw(); };
    return button;
  }));
  if(!data.areas.length) el('areas').append(node('p','No waiting pickups'));
  el('count').textContent=data.riders.length+' riders shown';
  renderTables();
  draw();
}
el('filter').onchange=el('category').onchange=renderTables;

// Local equirectangular projection for a city. No map tiles or rider data leave this origin.
const canvas=el('map'), ctx=canvas.getContext('2d');
let center,scale,markers=[],drag;
function draw() {
  const w=canvas.clientWidth,h=canvas.clientHeight;
  if (!data || !w || !h) return;
  const dpr=window.devicePixelRatio || 1;
  canvas.width=w*dpr;
  canvas.height=h*dpr;
  ctx.scale(dpr,dpr);
  const points=[...data.areas,...data.riders];
  const limits=key=>[Math.min(...points.map(p=>p[key])),Math.max(...points.map(p=>p[key]))];
  if (!center && points.length) {
    const [south,north]=limits('lat'),[west,east]=limits('lng');
    center={lat:(north+south)/2,lng:(west+east)/2};
    scale=Math.min((w-90)/Math.max(750,(east-west)*metersX()),(h-90)/Math.max(750,(north-south)*111195));
  }
  const grid=scale ? Math.pow(10,Math.floor(Math.log10(105/scale))) : 1;
  const step=scale ? grid*scale*(grid*scale<40?5:1) : 52;
  ctx.strokeStyle='#284749';
  ctx.lineWidth=1;
  for(let x=(center ? -center.lng*metersX()*scale+w/2:0)%step;x<w;x+=step) {
    ctx.beginPath();ctx.moveTo(x,0);ctx.lineTo(x,h);ctx.stroke();
  }
  for(let y=(center ? center.lat*111195*scale+h/2:0)%step;y<h;y+=step) {
    ctx.beginPath();ctx.moveTo(0,y);ctx.lineTo(w,y);ctx.stroke();
  }
  ctx.fillStyle='#cedfda';ctx.font='12px system-ui';
  markers=[];
  if (!points.length) {
    ctx.textAlign='center';ctx.fillText('Waiting for riders or pickups',w/2,h/2);
    return;
  }
  ctx.fillText('↑ N     '+center.lat.toFixed(4)+'°, '+center.lng.toFixed(4)+'°',14,24);
  const meters=step/scale;
  ctx.fillText(meters>=1000?(meters/1000).toFixed(1)+' km':Math.round(meters)+' m',w-step-18,h-22);
  ctx.fillRect(w-step-18,h-15,step,2);
  for (const p of points) {
    const x=w/2+(p.lng-center.lng)*metersX()*scale;
    const y=h/2+(center.lat-p.lat)*111195*scale;
    const color=p.rider_id?(p.assigned>1?'#ffbf46':p.load?'#5bb4ff':'#42e9b2'):p.surge?'#ff6d52':'#ffffff';
    ctx.beginPath();
    ctx.arc(x,y,p.surge ? p.radius_m*scale : 10,0,Math.PI*2);
    ctx.fillStyle=color+'25';ctx.fill();
    ctx.beginPath();
    if(p.id) ctx.rect(x-5,y-5,10,10);
    else ctx.arc(x,y,4.5,0,Math.PI*2);
    ctx.fillStyle=color;ctx.fill();ctx.strokeStyle='#0b292a';ctx.stroke();
    markers.push({x,y,label:p.id?'Pickup '+short(p.id)+' · '+p.waiting_orders+' waiting':'Rider '+short(p.rider_id)+' · '+p.assigned+' assigned'});
  }
}
function metersX(){ return 111195*Math.max(0.01,Math.cos(center.lat*Math.PI/180)); }
function zoom(factor){ if(center){scale=Math.max(0.000001,Math.min(8,scale*factor));draw();} }
el('plus').onclick=()=>zoom(1.6);
el('minus').onclick=()=>zoom(1/1.6);
el('fit').onclick=()=>{center=scale=null;draw();};
canvas.onpointerdown=e=>{
  if(!center) return;
  canvas.setPointerCapture(e.pointerId);
  drag={x:e.clientX,y:e.clientY,...center};
  const m=markers.findLast(p=>Math.hypot(p.x-e.offsetX,p.y-e.offsetY)<13);
  el('point').textContent=m?.label ?? 'Drag to pan · Select a marker';
};
canvas.onpointermove=e=>{
  if(!drag || !center)return;
  center.lat=Math.max(-90,Math.min(90,drag.lat+(e.clientY-drag.y)/(111195*scale)));
  center.lng=drag.lng-(e.clientX-drag.x)/(metersX()*scale);
  draw();
};
canvas.onlostpointercapture=()=>{drag=null;};
new ResizeObserver(draw).observe(canvas);
function signedIn(ok) {
  el('login').hidden=ok;
  nav.hidden=el('session').hidden=el('overview').hidden=!ok;
}
function logout(message='') {
  clearTimeout(timer);pending?.abort();pending=null;
  token='';data=center=scale=drag=null;markers=[];
  signedIn(false);
  el('error').textContent=message;
  el('token').value='';
  for(const id of ['alerts','orders','areas','cards','health']) el(id).replaceChildren();
  ctx.clearRect(0,0,canvas.width,canvas.height);
  el('point').textContent='Select a marker for details';
  location.hash='';
}
async function refresh() {
  if(pending || !token) return;
  clearTimeout(timer);
  const control=pending=new AbortController();
  submit.disabled=el('refresh').disabled=true;
  try {
    const r=await fetch('/api/admin/operations',{headers:{Authorization:'Bearer '+token},
      signal:AbortSignal.any([control.signal,AbortSignal.timeout(12000)]),cache:'no-store'});
    if(control.signal.aborted) return;
    if([401,403].includes(r.status)) return logout('Use a valid, unexpired admin token.');
    if(!r.ok) throw new Error();
    const result=await r.json();
    if(control.signal.aborted) return;
    data=result;
    signedIn(true);
    el('token').value='';
    el('warning').hidden=true;
    setPill('state','Live','good');
    render();
  } catch {
    if(control.signal.aborted) return;
    if(!data) return logout('Could not load operations. Check the service and try again.');
    setPill('state','Stale','warn');
    el('warning').hidden=false;
    el('warning').textContent='Refresh failed. Showing the last successful update.';
  } finally {
    if(pending===control) {
      pending=null;
      timer=setTimeout(refresh,5000);
    }
    if(!pending) submit.disabled=el('refresh').disabled=false;
  }
}
form.onsubmit=e=>{e.preventDefault();token=el('token').value.trim();refresh();};
el('refresh').onclick=refresh;
el('logout').onclick=()=>logout();
function selectSection(){
  for(const link of nav.querySelectorAll('a')) link.classList.toggle('selected',link.hash===(location.hash || '#overview'));
}
window.onhashchange=selectSection;
selectSection();
