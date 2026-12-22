import { randomUUID } from 'node:crypto';
import type { Pool } from 'pg';
import type { Role } from './http.js';
import { transaction } from './db.js';

export type Point = { lat: number; lng: number };
export type ActorSeed = { riders: number; restaurants: number; customers: number; near: Point; rider_capacity: number };

export async function seedActors(db: Pool, options: ActorSeed) {
  const ids = (count: number) => Array.from({ length: count }, () => randomUUID());
  const riders = ids(options.riders);
  const restaurants = ids(options.restaurants);
  const customers = ids(options.customers);
  const { lat, lng } = options.near;
  await transaction(db, async client => {
    for (const [role, group] of Object.entries({ rider: riders, restaurant: restaurants, customer: customers })) {
      await client.query(
        `INSERT INTO actors (id,role,pickup) SELECT id,$2,
         CASE WHEN $2 = 'restaurant' THEN ST_SetSRID(ST_MakePoint($3,$4),4326)::geography END
         FROM unnest($1::uuid[]) AS id`, [group, role, lng, lat]
      );
    }
    await client.query(
      `INSERT INTO rider_slots (rider_id,slot)
       SELECT id,slot FROM unnest($1::uuid[]) AS id CROSS JOIN generate_series(1,$2) AS slot`, [riders, options.rider_capacity]
    );
    await client.query(
      `INSERT INTO rider_locations (rider_id,point,received_at)
       SELECT id,ST_SetSRID(ST_MakePoint($2,$3),4326)::geography,clock_timestamp()
       FROM unnest($1::uuid[]) AS id`, [riders, lng, lat]
    );
    await client.query(
      `INSERT INTO menu_items (restaurant_id,sku,price)
       SELECT id,'eval-meal',1200 FROM unnest($1::uuid[]) AS id`, [restaurants]
    );
  });
  return { riders, restaurants, customers };
}

export type SignActor = (payload: { sub: string; role: Role }) => Promise<string>;
export async function actorCredentials(seeded: Awaited<ReturnType<typeof seedActors>>, capacity: number, sign: SignActor) {
  const credentials = async (id: string, role: Role) => ({ id, token: await sign({ sub: id, role }) });
  return {
    riders: await Promise.all(seeded.riders.map(async id => ({ ...await credentials(id, 'rider'), capacity }))),
    restaurants: await Promise.all(seeded.restaurants.map(id => credentials(id, 'restaurant'))),
    customers: await Promise.all(seeded.customers.map(id => credentials(id, 'customer')))
  };
}
