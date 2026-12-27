import type { Point } from '../src/actors.js';

export type Scenario = 'standard' | 'burst';

// Retain the single-shop scenario for reproducible comparisons. In the burst
// scenario shops share a dispatch radius but competing orders have different drops.
export function workload(mode:Scenario, near:Point, riders:number, count:number, seconds:number) {
  const burst = mode==='burst';
  const shops = burst ? 5 : 1;
  const customers = burst ? 5 : 1;
  const areas = Array.from({ length:shops },(_,i) => {
    const angle = 2*Math.PI*i/shops;
    const pickup = burst ? {
      lat:near.lat+0.012*Math.cos(angle),lng:near.lng+0.012*Math.sin(angle)
    } : near;
    return { near:pickup,customers,restaurants:1,rider_capacity:2,
      riders:Math.floor(riders/shops)+Number(i<riders%shops) };
  });
  const windowMs = (seconds-20)*1000;
  const burstSize = 15;
  const orders = Array.from({ length:count },(_,i) => {
    const shop = i%shops;
    const pickup = areas[shop].near;
    const customer = i%(customers*shops);
    const at = burst ? windowMs*Math.floor(i/burstSize)/Math.ceil(count/burstSize)
      : windowMs*i/Math.max(1,count-1);
    const delivery = burst ? {
      lat:pickup.lat+0.014*Math.cos(2.4*i),lng:pickup.lng+0.014*Math.sin(2.4*i)
    } : { lat:pickup.lat+0.01,lng:pickup.lng+0.01 };
    return { shop,customer,at,delivery };
  });
  return { areas,orders };
}
