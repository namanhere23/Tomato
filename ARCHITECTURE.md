# Tomato Live architecture

## Processes and data flow

One container image serves all process roles. Run `migrate` once per rollout, keep the HTTP `api` running for orders, payments, rider pings and tracking, and keep at least one `worker` running for dispatch. The API and all workers share PostgreSQL with PostGIS.

```mermaid
flowchart LR
    C[Customer and restaurant] --> API[Fastify API]
    P[Mock payment provider] --> API
    R[Rider] --> API
    API --> DB[(PostgreSQL and PostGIS)]
    W[Dispatch workers] --> DB
    DB --> T[SSE gateway inside the API]
    T --> C
```

An order starts as PLACED. A verified payment marks it paid and allows the restaurant to move it to ACCEPTED. The restaurant then marks it READY. The assigned rider records PICKED_UP and DELIVERED. Cancellation before pickup releases any reserved slot and records a mock refund when applicable. The customer-scoped idempotency key and request fingerprint protect creation under retries.

## How dispatch prevents double assignment

The READY transition and its queue row commit together. A worker claims due jobs in short transactions with `FOR UPDATE SKIP LOCKED`. A ten-second lease and a unique lease token let another worker recover an abandoned job while fencing out a stale claimant. Workers lock the order and job, then skip locked rider guards during selection. Acceptance and pickup lock their order and the rider's first slot before locking pending jobs. This lets pickup withdraw a companion without waiting on another order lock.

The worker selects the nearest eligible rider within the configured pickup radius using PostGIS distance, location freshness and available slots. An offer reserves a provisioned slot immediately. The database permits one live offer per order and one live offer per slot. A separate assignment row has the order ID as its primary key. Acceptance confirms the offer and inserts that assignment in the same transaction. Delivery and cancellation release the slot. These constraints apply across every worker and API instance. See the [dispatch implementation](src/dispatch.ts) and [database constraints](migrations/001_initial.sql).

## Choosing and updating a shared route

[Routing](src/routing.ts) materializes nearby online riders and live reservations once per dispatch decision. It counts idle riders and READY jobs without a current pending offer in the same geographic radius and SQL snapshot. The restaurant dispatch summary uses that same policy. When at least two jobs are waiting and demand exceeds idle supply, a shared route may add up to 20% and 500 metres. Otherwise the caps are 10% and 250 metres.

The first order must still be READY at second reservation. For a shared restaurant P and drops A and B, the shorter trip has length `min(PA, PB) + AB`. The detour over the longer solo trip is that length minus `max(PA, PB)`. PostGIS uses spherical distances, so the route is an estimate. Distance to pickup ranks eligible riders first. An existing compatible order wins equal-distance ties, then rider ID. There is no waiting period to fill a batch.

Workers lock the rider's first slot as a common guard even for a second reservation. Under READ COMMITTED the insertion statement rechecks the set of live offers and the companion's state after acquiring the guard. If the set changed, the worker releases the lease and retries. Delivery, cancellation and expiry remove live offers as before. The current route is derived from accepted offers, so no separate route record can drift from the assignments. The route is advisory and riders can still complete either order first.

Pickup withdraws still-pending offers and resets the corresponding jobs' deadlines and leases within the same transaction. Previously tried riders stay in the exclusion list. If acceptance wins the guard first, the accepted batch remains intact. Otherwise a late acceptance sees the withdrawal. Acceptance also checks for any accepted order already in transit or from a different restaurant before admitting another stop.

The rider route and tracking query both order drops by distance from pickup, breaking ties by order ID. The pickup allowance applies until both orders are collected. The second ETA includes travel via the first destination and 45 seconds for that handoff. When the other order closes the next snapshot returns to the direct ETA.

## What happens after the 30-second deadline

The accept endpoint checks the PostgreSQL clock after acquiring its locks and guards the final update with the deadline. An offer that expires while an accept request waits on a row lock returns `409 OFFER_EXPIRED` without creating an assignment. A retry of an already successful accept returns the recorded assignment.

The worker wakes at the deadline, expires the pending offer and releases its reservation. The next dispatch run skips riders already tried in that round. An accepted rider going offline makes tracking stale and starts the recovery grace period.

New jobs and pending offer deadlines have zero misses and always qualify when due. For jobs that already missed, each queue poll checks supply once per distinct restaurant. A fresh rider inside the configured radius must be idle or have room for a second pickup at that restaurant. Otherwise the worker leaves the job in place without renewing a lease, rewriting the row or running the full routing query. A new ping or released slot makes due jobs eligible on the next poll. The normal route, detour, capacity and locking checks still apply. A waiting order remains visible in queue depth until assignment or cancellation.

## Offline recovery and escalation

Every five seconds each worker checks up to 32 stale active assignments. The sweep locks orders with `SKIP LOCKED` in rider and order ID order, then checks the latest ping under a row lock. Pickup and cancellation take the same order lock. If pickup wins, the job can only escalate to operations. If release wins, the old rider fails the ownership check. The worker records the former acceptance in `rider_incidents`, closes its offer, removes the current assignment and enqueues a replacement atomically. At most one open escalation can reference a given offer. The worker records a heartbeat after a successful sweep. The dashboard reports a degraded worker after 20 seconds without a heartbeat.

## How location writes scale

A ping upserts one latest-location row keyed by rider ID. It updates a PostGIS point and a server-side receipt timestamp without touching slot or order rows. A GiST index supports radius filtering, and dispatch excludes riders whose last ping is at least 60 seconds old. The documented rider cadence is one ping every five seconds. At 100 moving riders that produces about 20 location writes per second.

An authenticated ping uses a prepared statement to lock the previous fix, upsert the latest point and aggregate anomaly evidence by rider and reason. Device timestamps are optional. A sample at least 60 seconds old, over 30 seconds ahead, or older than the last accepted device sample is ignored. Only server receipt time determines freshness. During a gap of at most 60 seconds a jump over 5 km or movement beyond 100 m plus 85 m/s times the elapsed seconds triggers review. These thresholds tolerate GPS noise and avoid automatic penalties. Invalid coordinate attempts are counted separately. No GPS trail is retained.

SSE sends an immediate snapshot and checks subscribed orders with one batched query per API instance per second. Each status change writes an event in the order transaction. The query reads each order's short, indexed event history alongside its current snapshot. When transitions occur between polls, the gateway emits them in commit order before the latest snapshot. Reconnecting starts with the current state. The stream sends heartbeats and closes after the terminal snapshot.

ETA uses geographic distance, a configurable road factor and a city speed estimate. Before pickup it includes both legs and a pickup allowance. After pickup it uses the remaining delivery leg. A stale or unavailable location yields an unknown ETA.

## Payments and support

The webhook verifies the timestamp and an HMAC signature over the exact raw body. The order lock and unique provider event ID and order ID make payment processing atomic and replay-safe. A valid event must match the order total. Duplicate events receive `409 PAYMENT_REPLAY`.

The support endpoint checks customer ownership before contacting the model. The server binds the authorized order ID to a zero-argument `get_order_facts` tool. It sends the status, dispatch evidence, delay classification and ETA back under the model's call ID. The model selects a progress update, delay explanation or both. The API reloads the order after the model responds, renders the selected template from fresh facts and records the classification in `support_checks`. Invalid arguments, a provider failure or unrecognized output trigger local template selection.

## Delay estimator

The delivery clock starts at placement. The kitchen clock starts at the restaurant's ACCEPTED event from `order_events`. Historical samples measure the interval from that event until READY. Trips without a valid acceptance event are excluded. Rider acceptance starts a separate travel clock.

For each restaurant the forecast reads up to 100 completed trips from the last 30 days. It selects the 15 closest by pickup-to-drop distance and estimates the median preparation, dispatch and delivery durations separately. Below five samples it uses 12 minutes for preparation, one minute for dispatch and estimated travel plus a one-minute pickup allowance. Live route ETA replaces the remaining estimate after assignment. The 30-minute default target is configurable. No numeric forecast is returned for closed orders or stale riders.

High risk indicates a stale rider, an elapsed target, projected delay of at least five minutes, or at least two minutes waiting for assignment. Medium risk includes the final 15% of the target, slower preparation, repeated offers and dispatch waits of at least one minute. This transparent risk classification has no calibrated probability. The forecast is recomputed on demand, including during the dashboard refresh.

## Run the evaluator

Use the [README](README.md) to configure `ENABLE_EVAL_HOOKS=true` and `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` on the isolated evaluator deployment. Route its public HTTPS URL to the API and keep the worker and PostgreSQL available for the full judging window. Its reverse proxy must preserve SSE streaming. Verify `/healthz`, `/docs`, an authenticated SSE session and the payment-to-delivery flow on the final hostname before submitting.

