# Tomato Live technical walkthrough

## Five-minute demo

**0:00–0:45 · Show the contract.** Open [Swagger](https://p01--tomato-live--pmc89h795z7b.code.run/docs/) and the dashboard in separate tabs. Sign in privately before sharing the dashboard. Show the worker heartbeat, online riders and queue. Explain that the API and worker use the same Docker image and separate database pools.

**0:45–1:45 · Place an order.** Follow the [API walkthrough](README.md#api-walkthrough) on an isolated database. Create a customer, restaurant and two riders. Submit the same order twice with the same key. Compare the IDs. Show that a changed request with the same key conflicts and that restaurant acceptance before payment fails. Sign the exact webhook bytes. A valid payment allows acceptance and a repeated event returns 409.

**1:45–2:45 · Explain dispatch.** Mark the order READY and inspect the rider's offers. The HTTP handler writes a queue row in the same transaction as the status. A separate worker claims it, finds a rider and creates a 30-second offer. Accept with the rider token and mark the order picked up. Move the rider twice and show the customer's SSE stream updating. Mark it delivered and show ETA zero.

**2:45–3:45 · Demonstrate failure handling.** Show the expiry, parallel acceptance and recovery tests. Explain the difference between losing contact before pickup and losing contact in transit. Show the route and local surge checks with the bonus script.

**3:45–5:00 · Present evidence.** Show the [CI run list](https://github.com/namanhere23/Tomato/actions), the simulator's timing and database audit, and the support verification output. Clearly label local, CI and live measurements. Keep real JWTs, provider keys and connection strings off-screen.

## Questions to expect

### How do you prevent double assignment?

The worker locks the order, verifies its lease, then locks the rider's first slot as a common guard. The insert checks occupancy again. Two partial unique indexes on live offers protect the order and each physical slot. The assignments table has the order ID as its primary key. A concurrent loser retries. Repeating an accepted offer returns the recorded assignment. See [dispatch](src/dispatch.ts) and [constraints](migrations/001_initial.sql).

### What happens when a rider accepts late?

The endpoint checks PostgreSQL time after acquiring locks. The final update also checks the deadline. An expired attempt gets HTTP 409 even if the worker has yet to mark the offer expired. The next attempt excludes riders tried in that round. Expiration jobs remain eligible when there are no nearby riders.

### How do location writes scale?

One hundred riders sending a ping every five seconds average 20 location writes per second. Each ping upserts a single latest location. A spatial index supports radius searches. Dispatch excludes riders with a last receipt at least 60 seconds old. A single batched read per gateway tick serves all watched orders. The gateway replays intervening status commits and only sends changed snapshots. A reconnect starts at the current state.

### Why did database CPU stay high when traffic stopped?

Every stranded order previously repeated a full routing search. Workers now check potential supply once per pickup restaurant before retrying missed orders. Old work remains durable. A fresh ping or released slot makes it eligible again. Offer polls share a database read, and the API bounds concurrent work before it reaches PostgreSQL. Monitor queue depth, retry counts, worker heartbeat, HTTP 503 responses and database CPU together.

### How do you handle a crash or rider disconnect?

An abandoned worker lease expires after ten seconds. A new claim replaces the old token. A stale worker cannot commit using the old token. Before pickup, a rider who goes silent for 60 seconds plus the configured grace period loses the assignment. The incident is archived and the job requeued. After pickup the rider keeps the order and operations gets an alert.

### How does Muse Spark stay grounded?

The service verifies customer ownership first. The model can call a single tool with no order ID parameter. The backend selects the authorized order and returns current facts. The model selects a template and the API reads the facts again before rendering. When the model is unavailable or returns an invalid selection, the API labels the response as a fallback. A predicted delay is an estimate, and an unknown cause stays unknown.

### What would you change for a larger deployment?

Measure p95 latency and database saturation at peak arrival rates. Use a shared rate limiter across replicas, benchmark spatial queries against realistic city distributions and size the total connection budget across services. The test webhook secret and fixture endpoint belong only on the evaluator environment. Route ETA currently uses geographic distance, a road factor and configured speed. It does not model real-time traffic.

## Commands for a local rehearsal

Run with a disposable PostGIS database and the variables described in the [README](README.md).

```sh
pnpm test
pnpm simulate --local --orders 300 --riders 100 --seconds 120
```

For the bonus checks, start a separate API and worker with evaluation enabled. The support check uses live provider quota.

```sh
export TOMATO_BASE_URL=http://127.0.0.1:3000
node dist/scripts/check-bonus.js
node dist/scripts/check-support.js
```

The simulator checks every status sequence, movement, ETA change and final event. Only a delivery response received by the deadline counts. The local audit additionally checks assignment uniqueness, payments, peak rider occupancy and queue drainage. A failed run should be investigated before another run in the same area.
