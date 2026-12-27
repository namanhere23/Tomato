import assert from 'node:assert/strict';
import { test } from 'node:test';
import { snapshot } from '../src/tracking.js';

// Synthetic city journeys. Seconds are relative to departure from pickup, with
// positions in metres east/north of the restaurant. The driving schedule is
// independent of the ETA model. Repeated points represent stops at lights,
// pickup waits and handoffs. A paired trip marks the first delivery by time.
type Fix = [seconds:number,east:number,north:number];
type Journey = { name:string; fixes:Fix[]; firstDrop?:number };
const journeys:Journey[] = [
  { name:'short grid',fixes:[
    [-105,-350,0],[-55,0,0],[0,0,0],[55,400,0],[70,400,0],[125,400,350],[185,800,350]
  ] },
  { name:'arterial',fixes:[
    [-140,0,-650],[-65,0,0],[0,0,0],[100,850,150],[130,850,150],[265,1700,700],[385,2650,750]
  ] },
  { name:'rush hour',fixes:[
    [-200,-700,-200],[-90,0,0],[0,0,0],[105,500,0],[150,500,0],[250,900,300],[370,1550,300]
  ] },
  { name:'river crossing',fixes:[
    [-115,300,-400],[-40,0,0],[0,0,0],[85,0,600],[200,850,600],[260,850,190],[350,1500,190]
  ] },
  { name:'two northbound',firstDrop:160,fixes:[
    [-155,-550,0],[-75,0,0],[0,0,0],[85,0,650],[110,0,650],[160,100,1000],
    [195,100,1000],[280,100,1600],[400,350,2300]
  ] },
  { name:'long handoff',firstDrop:245,fixes:[
    [-140,0,525],[-60,0,0],[0,0,0],[65,450,0],[125,450,370],[155,450,370],
    [245,1050,370],[320,1050,370],[415,1720,370],[490,2060,650]
  ] },
  { name:'paired express',firstDrop:120,fixes:[
    [-95,-400,0],[-45,0,0],[0,0,0],[65,580,100],[120,980,210],[165,980,210],
    [300,2020,560],[325,2020,560],[415,2830,560]
  ] },
  { name:'paired detour',firstDrop:210,fixes:[
    [-195,450,-600],[-85,0,0],[0,0,0],[80,0,-500],[130,-350,-500],[210,-350,-1000],
    [260,-350,-1000],[335,-850,-1000],[435,-850,-1680],[490,-740,-2040]
  ] }
];

function position(fixes:Fix[],t:number):Fix {
  const end=fixes.findIndex(([at])=>at>t);
  const [a,x,y]=fixes[end-1];
  const [b,u,v]=fixes[end];
  const fraction=(t-a)/(b-a);
  return [t,x+(u-x)*fraction,y+(v-y)*fraction];
}
const metres = (a:Fix,b:Fix) => Math.hypot(a[1]-b[1],a[2]-b[2]);
const pickup:Fix=[0,0,0];

for (const route of ['solo','batched'] as const) {
  test(`ETA replay against timed ${route} journeys`,t=>{
    const errors:number[]=[];
    const departure:number[]=[];
    for (const {name,fixes,firstDrop} of journeys) {
      if ((route==='batched') !== (firstDrop!==undefined)) continue;
      const first=fixes.find(([s])=>s===firstDrop);
      const last=fixes.at(-1)!;
      if (route==='batched') assert.ok(first && metres(pickup,first)<metres(pickup,last));
      for (const drop of first ? [first,last] : [last]) {
        for (let s=fixes[0][0];s<drop[0];s+=5) {
          const rider=position(fixes,s);
          const via=first && drop===last && s<first[0] ? first : null;
          const value=snapshot({
            id:name,status:s<0?'READY':'PICKED_UP',rider_id:'test',pending:false,
            received_at:new Date(1700000000000+s*1000),stale:false,
            lat:rider[2]/111195,lng:rider[1]/111195,
            to_pickup:metres(rider,pickup),delivery_leg:metres(pickup,drop),to_delivery:metres(rider,drop),
            shared_pickup:first && s<first[0] ? s<0 : null,
            first_leg:via && metres(pickup,via),first_from_rider:via && metres(rider,via),
            between_drops:via && metres(via,drop)
          });
          assert.ok(value.eta_seconds!==null && Number.isFinite(value.eta_seconds),name);
          const error=Math.abs(s+value.eta_seconds-drop[0]);
          errors.push(error);
          if (s===0) departure.push(error);
        }
      }
    }
    errors.sort((a,b)=>a-b);
    assert.equal(departure.length,route==='solo'?4:8);
    const median=(errors[Math.floor((errors.length-1)/2)]+errors[Math.floor(errors.length/2)])/2;
    const p95=errors[Math.ceil(errors.length*0.95)-1];
    t.diagnostic(JSON.stringify({route,samples:errors.length,drops:departure.length,
      median_absolute_error_s:median,p95_absolute_error_s:p95,worst_departure_error_s:Math.max(...departure)}));
    // Regression budgets for these fixtures only. Production error is measured separately.
    assert.ok(median<=60 && p95<=150,'Replay ETA error exceeded its budget');
    assert.ok(Math.max(...departure)<=180,'Departure estimate missed by more than three minutes');
  });
}
