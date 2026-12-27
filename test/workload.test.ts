import assert from 'node:assert/strict';
import { test } from 'node:test';
import { workload } from '../scripts/workload.js';

const near = {lat:12.9716,lng:77.5946};

test('standard simulation preserves the one-shop timetable and destination',()=>{
  const {areas,orders}=workload('standard',near,100,300,120);
  assert.deepEqual(areas,[{near,riders:100,restaurants:1,customers:1,rider_capacity:2}]);
  assert.equal(orders.length,300);
  assert.equal(orders[0].at,0);
  assert.equal(orders.at(-1)?.at,100000);
  assert.ok(orders.every(({shop,customer,delivery})=>shop===0 && customer===0
    && delivery.lat===near.lat+0.01 && delivery.lng===near.lng+0.01));
});

test('burst simulation sends 20 waves of 15 orders across five shared pickup areas',()=>{
  const {areas,orders}=workload('burst',near,100,300,120);
  assert.deepEqual(areas.map(area=>area.riders),[20,20,20,20,20]);
  assert.equal(new Set(areas.map(a=>JSON.stringify(a.near))).size,5);
  assert.equal(new Set(orders.map(o=>o.customer)).size,25);
  assert.equal(new Set(orders.map(o=>JSON.stringify(o.delivery))).size,300);
  for (let wave=0;wave<20;wave++) {
    const batch=orders.filter(o=>o.at===wave*5000);
    assert.equal(batch.length,15);
    for (let shop=0;shop<5;shop++) assert.equal(batch.filter(o=>o.shop===shop).length,3);
  }
  const partial=workload('burst',near,7,17,45);
  assert.equal(partial.areas.reduce((n,area)=>n+area.riders,0),7);
  assert.equal(partial.orders.length,17);
  assert.equal(partial.orders.filter(o=>o.at>0).length,2);
});
