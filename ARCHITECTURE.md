# Tomato Live architecture

## Processes and data flow

One container image provides three commands. Run `migrate` once per rollout, keep the HTTP `api` running for orders, payments, rider pings and tracking, and keep at least one `worker` running for dispatch. The API and all workers share PostgreSQL with PostGIS.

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

The READY transition and its queue row commit together. A worker claims due jobs in short transactions with `FOR UPDATE SKIP LOCKED`. A ten-second lease and a unique lease token let another worker recover an abandoned job while fencing out a stale claimant. The processing and acceptance paths acquire locks in order → dispatch job → rider slot order where applicable.

The worker selects the nearest eligible rider within the configured pickup radius using PostGIS distance, location freshness and available slots. An offer reserves a provisioned slot immediately. The database permits one live offer per order and one live offer per slot. A separate assignment row has the order ID as its primary key. Acceptance confirms the offer and inserts that assignment in the same transaction. Delivery and cancellation release the slot. These constraints apply across every worker and API instance. See the [dispatch implementation](src/dispatch.ts) and [database constraints](migrations/001_initial.sql).

## What happens after the 30-second deadline

The accept endpoint checks the PostgreSQL clock after acquiring its locks and guards the final update with the deadline. An offer that expires while an accept request waits on a row lock returns `409 OFFER_EXPIRED` without creating an assignment. A retry of an already successful accept returns the recorded assignment.

The worker wakes at the deadline, expires the pending offer and releases its reservation. The next dispatch run skips riders already tried in that round. It keeps retrying READY orders when all riders are unavailable. An accepted rider going offline makes tracking stale while preserving the assignment.

## How location writes scale

A ping upserts one latest-location row keyed by rider ID. It updates a PostGIS point and a server-side receipt timestamp without touching slot or order rows. A GiST index supports radius filtering, and dispatch excludes riders whose last ping is at least 60 seconds old. The documented rider cadence is one ping every five seconds. At 100 moving riders that produces about 20 location writes per second.

SSE sends an immediate snapshot and checks subscribed orders with one batched query per API instance per second. Each status change writes an event in the order transaction. The query reads each order's short, indexed event history alongside its current snapshot. When transitions occur between polls, the gateway emits them in commit order before the latest snapshot. Reconnecting starts with the current state. The stream sends heartbeats and closes after the terminal snapshot.

ETA uses geographic distance, a configurable road factor and a city speed estimate. Before pickup it includes both legs and a pickup allowance. After pickup it uses the remaining delivery leg. A stale or unavailable location yields an unknown ETA.

## Payments and support

The webhook verifies the timestamp and an HMAC signature over the exact raw body. The order lock and unique provider event ID and order ID make payment processing atomic and replay-safe. A valid event must match the order total. Duplicate events receive `409 PAYMENT_REPLAY`.

The support endpoint checks customer ownership before contacting the model. The server binds the authorized order ID to a zero-argument `get_order_facts` tool. It sends the status, dispatch evidence, delay classification and ETA back under the model's call ID. The model selects a progress update, delay explanation or both. The API reloads the order after the model responds, renders the selected template from fresh facts and records the classification in `support_checks`. Invalid arguments, a provider failure or unrecognized output trigger local template selection.

## Run the evaluator

Use the [README](README.md) to configure `ENABLE_EVAL_HOOKS=true` and `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` on the isolated evaluator deployment. Route its public HTTPS URL to the API and keep the worker and PostgreSQL available for the full judging window. Its reverse proxy must preserve SSE streaming. Verify `/healthz`, `/docs`, an authenticated SSE session and the payment-to-delivery flow on the final hostname before submitting.

