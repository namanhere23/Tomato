import type { client, Credentials } from './client.js';

type Api = Pick<ReturnType<typeof client>, 'order' | 'status'>;
export type PendingTrip = { customer:Credentials; restaurant:Credentials; rider?:Credentials };

// Only use actors and order IDs created by this process. Read the actual state:
// a timed-out pickup or delivery may have committed before the connection closed.
export async function settleTrips(api:Api, trips:ReadonlyMap<string,PendingTrip>) {
  const pending = [...trips];
  const report = { cancelled:0, finished:0, alreadyClosed:0, unresolved:[] as string[] };
  await Promise.all(Array.from({length:4},async () => {
    while (pending.length) {
      const [id,{customer,restaurant,rider}] = pending.pop()!;
      try {
        const current = await api.order(customer,id);
        if (current.status==='DELIVERED' || current.status==='CANCELLED') {
          report.alreadyClosed++;
          continue;
        }
        if (current.status==='PICKED_UP') {
          if (!rider || rider.id!==current.rider_id) {
            report.unresolved.push(id);
            continue;
          }
          await api.status(rider,id,'DELIVERED');
          report.finished++;
        } else {
          await api.status(restaurant,id,'CANCELLED');
          report.cancelled++;
        }
      } catch {
        // Do not mask the original failure or print credentials.
        report.unresolved.push(id);
      }
    }
  }));
  return report;
}
