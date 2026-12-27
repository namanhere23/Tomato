# Tomato Live

Tomato Live is a Fastify API and an asynchronous dispatch worker backed by PostgreSQL with PostGIS. OpenAPI is served at `/docs/` and `/docs/json`. The generated contract includes success and error responses, Prometheus text output and the JSON shapes of the two SSE events.

**Northflank evaluation service** · [Swagger UI](https://p01--tomato-live--pmc89h795z7b.code.run/docs/) · [OpenAPI JSON](https://p01--tomato-live--pmc89h795z7b.code.run/docs/json) · [Readiness](https://p01--tomato-live--pmc89h795z7b.code.run/healthz) · [Admin dashboard](https://p01--tomato-live--pmc89h795z7b.code.run/dashboard)

For a guided demo, use the [technical walkthrough](WALKTHROUGH.md). See [ARCHITECTURE.md](ARCHITECTURE.md) for the dispatch invariants, offer timeouts, location write path and deployment layout.

## Run locally

Copy `.env.example` to `.env` for an isolated local setup. Keep `TEST_DATABASE_URL` on a disposable database, separate from your deployment. Requirements are Node.js 22+, pnpm 10, and PostgreSQL 17 or newer with PostGIS. Use Docker Compose to start the database, or set the database URLs to a compatible instance.

```sh
pnpm install --frozen-lockfile
docker compose up -d --wait db
pnpm build
pnpm migrate
pnpm start
```

Start `pnpm worker` in a second terminal. To use containers for the entire stack, run `docker compose up --build --scale worker=2`. The Compose database and API ports bind to loopback.

## API walkthrough

1. On an isolated evaluation deployment, set `ENABLE_EVAL_HOOKS=true` and `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`. Create fixtures with `POST /api/eval/actors` and `{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}`. The response has `riders` with `id`, `token`, and `capacity`, plus `restaurants` and `customers` with `id` and `token`. Outside evaluation, use the operator-only `pnpm actors` command for local credentials.
2. Send `Authorization: Bearer <customer token>`, `Idempotency-Key: <unique key>`, and `Content-Type: application/json` to `POST /api/orders`. Use the restaurant ID from the fixture and this body.

   ```json
   {
     "restaurant_id": "RESTAURANT_UUID",
     "delivery": {"lat": 12.9816, "lng": 77.6046},
     "items": [{"sku": "eval-meal", "quantity": 1}]
   }
   ```

   The response includes `id`, `status`, and `total`. The fixture menu price is 1200 minor currency units. An exact replay of a successful create returns the original snapshot. Read the current state with `GET /api/orders/:id`.
3. Send `POST /api/payments/webhook` with the event below. Set `X-Signature: t=<unix seconds>,v1=<hex>` where the hex value is HMAC-SHA256 over the timestamp, one period, and the exact raw JSON bytes, using the configured webhook secret. Send UTF-8 JSON with `Content-Type: application/json`. The parser authenticates the bytes first. Unsigned or incorrectly signed events return 401. Validly signed events with unknown fields at either level, a blank ID or a non-integer amount return 400 without reserving the event ID. The simulator includes a mock payment sender. The same provider event or a second payment for the same order returns `409 PAYMENT_REPLAY`.

   ```json
   {"id":"evt-123","type":"payment.succeeded","data":{"order_id":"ORDER_UUID","amount":1200}}
   ```

4. With the restaurant token, post `{"status":"ACCEPTED"}`, then `{"status":"READY"}`, to `POST /api/orders/:id/status`. A rider posts `{"lat":12.972,"lng":77.595}` to `POST /api/riders/:id/location` every five seconds. Poll `GET /api/riders/:id/offers` for `{"offers":[{"offer_id":"...","order_id":"..."}]}`. Send `POST /api/riders/:id/offers/:offerId/accept` with the selected rider token and no body. The assigned rider can then mark the order `PICKED_UP` and `DELIVERED` through the status endpoint.
5. Follow snapshots as the owning customer.

   ```sh
   curl -N -H "Authorization: Bearer $CUSTOMER_TOKEN" http://localhost:3000/api/orders/ORDER_UUID/track
   ```

   Each `tracking` event carries the order state, assignment, latest rider coordinates and age, stale flag, estimated arrival, and the snapshot time. When several transitions occur between snapshots, the stream sends the intermediate states first as `status` events with `order_id`, `status` and `occurred_at`. Read both event types for a complete timeline. The first event is an immediate snapshot. Reconnect with the same bearer header to obtain the current state. Browser clients can use streaming `fetch` to supply the header. The stream sends heartbeat comments and closes after the final status.
6. Send `{"order_id":"ORDER_UUID","question":"Why is my order late?"}` to `POST /api/support/ask` with the owner token. Set `META_API_KEY` in the API environment to enable Meta's `muse-spark-1.3`. Set `META_MODEL` to override the default with a compatible Meta text model. The API executes the requested `get_order_facts` tool for the authorized order, returns the facts to the model for response selection, and fills the answer with current database values. When the model skips the tool or the provider is unavailable or unconfigured, the API selects the response locally. The `support.source` field is `muse` only after the tool call, authorized lookup and model selection succeed. It is `fallback` otherwise. The top-level `status`, `delay_reason` and tracking data always come from the database.

To verify the real provider, run the following against your isolated API after building. It creates and cancels one unpaid order, exercises both questions and exits with an error on fallback. The model requests use your provider quota.

```sh
TOMATO_BASE_URL=https://your-api.example node dist/scripts/check-support.js
```

### Offer retries and closed orders

| Situation when the server acquires the lock | Result |
| --- | --- |
| First acceptance of a live offer | 200 with `order_id`, `offer_id` and `rider_id` |
| Retry for that active assignment, even after the initial 30 seconds | Same 200 result in READY or PICKED_UP |
| First acceptance after the deadline | 409 `OFFER_EXPIRED` |
| Reassigned, withdrawn, cancelled or completed offer | 409 `OFFER_UNAVAILABLE` |
| Stale rider with a pending, unexpired offer | 409 `RIDER_OFFLINE` |

The public `rider_id` represents the current assignment. It is null before assignment and after closure on order reads, status responses and tracking. A retry of the final status change still returns the closed order to the authorized actor.

The customer may cancel while PLACED. The owning restaurant or admin may cancel before pickup. Paid cancellations create a mock refund record and invalidate the live offer or close the assignment. API errors share the shape `{"error":{"code":"...","message":"...","request_id":"..."}}`.

## Operations and monitoring

Run `pnpm install --frozen-lockfile`, `pnpm build` and `pnpm migrate` before starting the new API and worker. The [operations migration](migrations/003_operations.sql) is additive. It uses the existing database. When upgrading an existing deployment, run the new image's `migrate` command once with the application's database URL before switching traffic. For a Northflank job using the default Docker entrypoint, the command argument is just `migrate`. The equivalent command in a shell inside the new image is `node dist/src/main.js migrate`. Check `/healthz` for readiness.

### Readiness checks

Both probes are public on the API service. A healthy response is HTTP 200 with `{"ok":true}`.

| Probe | What it checks | When to use it |
| --- | --- | --- |
| `GET /healthz` | Database access and the required schema version | API readiness |
| `GET /healthz/worker` | At least one worker completed a recovery sweep in the last 20 seconds | Dispatch monitoring and deployment checks |

The worker normally records a heartbeat every five seconds. A missing, unreadable or stale heartbeat returns HTTP 503 with error code `WORKER_UNAVAILABLE`. Check the worker logs and its database connection. The API can continue serving orders while dispatch recovers. The worker probe reports the shared fleet heartbeat, so also monitor queue age and individual replicas.

### Dashboard access

1. Run `node dist/src/main.js admin-token` in the API container shell. For local use, run `node --env-file=.env dist/src/main.js admin-token`. The command creates an admin actor and prints a 12-hour bearer token. Keep it private.
2. Open `/dashboard` on the API origin and enter the admin token. The sign-in page is public. Only admins can fetch the underlying data. The page keeps the token in memory until sign-out or reload.
3. Check the worker indicator and open escalations. The page polls every five seconds. The fleet map draws geographic positions on a local coordinate grid, supports pan, zoom and area focus, and sends no positions to third-party map services. It shows up to 500 online riders, eight busy pickup areas and risk for the 100 least recently updated active orders. The summary counts cover the entire fleet.

| Route | Access | What it returns |
| --- | --- | --- |
| `GET /api/admin/operations` | Admin | Current fleet, queue, surge, risk, GPS flags and recovery incidents |
| `GET /metrics` | Admin | Prometheus text exposition with HTTP histograms, counters and database gauges |
| `GET /api/orders/:id/delay` | Same permissions as order details | Risk, target, estimated delay, reason, suggested action and history sample count |

Scrape `/metrics` with an admin bearer token. Rotate the token before expiry and keep it out of source control. The registry uses route templates and omits rider and order IDs. HTTP durations include the lifetime of streaming requests. `tomato_ai_tokens_total` counts usage reported by Meta and `tomato_support_answers_total` distinguishes model and fallback selections. These counters reset on API restart. Database summaries include queue depth, online rider utilization, assignment success, mean and p95 assignment time, offer expiration ratio, disconnections and worker health. Ratios with no observations return NaN. A separate Prometheus server is optional.

### Measuring ETA accuracy

`tomato_eta_absolute_error_seconds` measures the absolute difference between the first fresh ETA observed after pickup and the recorded DELIVERED event. Paired orders wait until both pickups are complete. The gateway keeps one timestamp and route type per continuously tracked order. Duplicate clients on one gateway share the same measurement. The last disconnect discards the sample. Each API replica measures its own subscriptions. A rider marking delivery late also affects this metric.

For a rolling p95 by route type, use the following PromQL query. Change `0.95` to `0.50` to estimate the median. Inspect `_count` before interpreting a low-volume series.

```promql
histogram_quantile(0.95, sum by (le, route_type) (rate(tomato_eta_absolute_error_seconds_bucket[1h])))
```

Separate evaluation traffic from real trips. The load simulator compresses delivery to 11 seconds. Its measurements describe throughput. The [timed replay tests](test/eta.test.ts) independently check arrival estimates on eight synthetic journeys that include grid turns, traffic stops, pickup waits, detours and two-drop handoffs. After building, run `node dist/test/eta.test.js` without a database. It reports median and p95 absolute error over five-second samples, plus worst departure error for solo and batched trips. The replay budgets of 60, 150 and 180 seconds respectively apply only to those fixtures. Field accuracy requires observations from real deliveries.

### Recovery, delay and GPS behavior

- **Before pickup** a rider becomes offline at 60 seconds. After another `REASSIGN_GRACE_SECONDS` (default 30), a worker archives the old acceptance, releases the slot and queues another offer. The original rider loses order access. The next attempt skips that rider.
- **After pickup** the worker keeps the assignment and opens a contact alert. The alert closes on a fresh ping or completed delivery. Workers scan in batches every five seconds. Alerts are visible inside the dashboard.
- **Delay forecasts** measure the full delivery target from placement. A paid PLACED order reports `RESTAURANT_CONFIRMATION_PENDING`. Kitchen time starts at the restaurant's ACCEPTED event. The model uses recent trips of similar distance, dispatch wait and live route ETA. With fewer than five comparable trips it uses documented defaults. Stale tracking yields an unknown numeric delay. The target is configurable with `DELIVERY_TARGET_MINUTES` (default 30). Dashboard polling never calls Muse.
- **Support** accepts questions of 1–500 characters with at least one non-whitespace character. Blank questions return HTTP 400 with `VALIDATION_ERROR` before consuming the customer quota or calling Muse. Progress answers include any known pending step, even if the question only hints at a delay. When the cause is unknown, a delay question gets the available facts and an explicit statement that the cause is unknown.
- **GPS checks** accept the existing `{lat,lng}` payload plus an optional ISO `observed_at` timestamp. Invalid coordinates return 400. Old, duplicate, out-of-order or excessively future-dated samples cannot refresh presence. A successful response with `stored:false` means the sample was ignored. Large jumps and high speed are advisory flags, retained for review without suspending the rider. The first measured point initializes the movement baseline.

## Dispatch bonuses

Apply migration 003 before enabling the new operations features. Deploy the API and worker from the same revision and keep `DISPATCH_RADIUS_METERS` identical on both (default 5000).

### Shared delivery routes

The worker can reserve a second slot before pickup when both orders share a restaurant and the extra distance fits the current limits. It keeps the nearest eligible rider first. A rider with capacity one always gets a solo route. Routes have at most two concurrent orders even if the rider has a higher carrying capacity.

Accept both offers before marking either order PICKED_UP. Pickup withdraws outstanding offers for that rider and makes those orders immediately eligible for redispatch. Accepting a withdrawn offer returns HTTP 409 with `OFFER_UNAVAILABLE`. Both stops remain on the route if the rider already accepted both offers.

Call `GET /api/riders/:id/route` with that rider's bearer token. An accepted pair returns `batched: true` with a single pickup and two dropoffs in recommended order. Pickup stops include the remaining order IDs. Dropoffs contain one order ID each. The itinerary updates as orders leave the route. Customer SSE and support account for the earlier drop without disclosing the other order or its destination.

### Surge-aware assignment

Call `GET /api/restaurants/:id/dispatch` with the owning restaurant's bearer token to see local demand, idle supply and limits. Surge starts when at least two READY orders need offers and they outnumber fresh idle riders in the pickup radius. Each dispatch attempt recalculates the policy.

| Policy | Max extra distance | Max extra fraction of longer direct trip |
| --- | ---: | ---: |
| Normal | 250 m | 10% |
| Surge | 500 m | 20% |

Both limits apply. Prices, the pickup radius, rider freshness and capacity guarantees stay the same.

### API limits

Each route has a separate continuously refilling token bucket. A full bucket holds one minute of requests. Responses report `X-RateLimit-Limit` and `X-RateLimit-Remaining`. Exhaustion returns HTTP 429 with `RATE_LIMITED` and `Retry-After` in seconds.

| Route | Scope | Requests per minute |
| --- | --- | ---: |
| Support questions | Customer | 10 |
| Location updates | Rider | 120 |
| Offer polls | Rider | 600 |
| Route reads | Rider | 120 |
| Dispatch summaries | Restaurant | 60 |
| Evaluator fixture creation | Connection IP | 60 |

Limits are per API process and reset on restart. Multiple replicas need a shared store for a global quota. Behind a proxy, fixture requests can share the proxy IP. Actor quotas use the verified token subject.

### Check a deployed evaluation instance

After building, run this command from the project directory against an isolated evaluator deployment with one API replica and a running worker.

```sh
TOMATO_BASE_URL=https://your-api.example PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test node dist/scripts/check-bonus.js
```

The script creates a rider, customer, restaurant and four paid test orders in a randomized pickup area. It verifies surge, a shared route, a support rate limit and recovery after cancellation. It exercises support with a nonexistent order so ownership checks prevent paid model calls. It cancels its orders and leaves the synthetic actors and order history for auditing.

## Verify

```sh
pnpm test
pnpm simulate --local
pnpm simulate --local --orders 300 --riders 100 --seconds 120
pnpm simulate --local --scenario burst --orders 300 --riders 100 --seconds 120
```

Set `TEST_DATABASE_URL` to a disposable or development database with PostGIS and schema-creation permissions. The integration suite and local simulator create uniquely named schemas and remove them afterward. The simulator uses HTTP, two concurrent workers and signed payment events. It opens an SSE stream for every order and checks each status sequence, movement, ETA change and terminal event. It measures ping latency, movement delivery time and time from READY to both first offer and rider acceptance. The database audit checks assignment and payment counts, historical rider slot occupancy, overlapping offer intervals per order, outstanding reservations and the dispatch backlog. It verifies the number of distinct restaurants, customers and destinations. A failed local run also prints pool and queue diagnostics. Orders arrive throughout the run and riders complete deliveries to recycle capacity.

The simulator defaults to 200 orders and 100 riders. Omitting `--local` exercises an existing evaluator deployment through its HTTP API. Set `TOMATO_BASE_URL` in that mode. The direct database audit runs in local mode.

For a deployed evaluation environment, run `pnpm build` and then use the following command with your API origin.

```sh
TOMATO_BASE_URL=https://your-api.example PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test pnpm simulate --orders 300 --riders 100 --seconds 120
```

CI runs two scenarios with 100 riders and 300 orders in 120 seconds. The default `standard` scenario spreads arrivals evenly over the first 100 seconds at one restaurant. The `burst` scenario sends 20 groups of 15 orders every five seconds, from second 0 through second 95. Five restaurants share a pickup area with 25 customers and 300 distinct destinations. Each order is tracked using its owner's token. The same mode is available on isolated deployments by adding `--scenario burst` to the remote command.

Payment and the initial PLACED tracking snapshot run concurrently. Both must succeed before restaurant acceptance. Each rider sends a location every five seconds. While orders await assignment, 100 riders stagger offer checks at 1.25-second intervals per rider, including request time. Larger fleets slow the cadence to target at most 80 polls per second in aggregate. Riders finish accepting the current batch before pickup and pause offer polling until delivery. HTTPS hosts supporting HTTP/2 use separate connections for order updates, offer polls, location writes and tracking. Local runs use separate API and worker database pools as in the two-service deployment.

Each delivery waits 11 seconds after pickup confirmation. Only successful delivery responses received by the deadline count. The simulator prints progress every 15 seconds and reports the last pickup and delivery times relative to the scenario start. Client-side READY timings start when the restaurant sends the request and include network time. The additional local database audit measures from the stored READY timestamp. Tracking checks may finish after the delivery deadline.

After a failure or interruption, wait for the remote cleanup report. To isolate a rerun, set `--lat` and `--lng` to a pickup point outside the previous dispatch radius. This changes only the simulated coordinates.

The **Tomato Live deployment test** in GitHub Actions is manual. Run it on `main` after Northflank has finished deploying. It sends three consecutive 300-order trials to the evaluation API, stops on failure and records run IDs in the logs. It creates real test records, so avoid overlapping it with another evaluation or restarting the API during the run. Leave at least 60 seconds between workflow runs for earlier riders to go offline. This check observes assignments and SSE over HTTP. Use the local simulator for a direct SQL audit.

## Deploy on Northflank

Build the root Dockerfile from the same Git commit for both services in one project. The entrypoint already runs `node dist/src/main.js`. Use a private PostgreSQL 17 addon with PostGIS in the same region. Enable PostGIS once with a database administrator if necessary. Use the same private application connection URI for both services and the migration job.

| Workload | Command argument | Networking | Environment |
| --- | --- | --- | --- |
| tomato-live | Default (`api`) | Public HTTP 3000 with HTTPS at the edge | `DATABASE_URL`, `JWT_SECRET`, `PAYMENT_WEBHOOK_SECRET`, `PORT=3000`, `META_API_KEY`, `META_MODEL=muse-spark-1.3` |
| tomato-worker | `worker` | No public port | `DATABASE_URL` |
| One-off migration | `migrate` | No public port | `DATABASE_URL` |

1. For a new database, run the migration job before enabling traffic. Generate a random JWT secret with `openssl rand -hex 32`. A change to this secret invalidates existing bearer tokens.
2. Only on the isolated evaluator service, set `ENABLE_EVAL_HOOKS=true` and use the designated test signing secret from the API walkthrough. Keep administrator credentials and `TEST_DATABASE_URL` out of runtime variables.
3. Check `/healthz` for migration readiness and `/healthz/worker` for a recent heartbeat. The manual deployment workflow checks both before creating any orders.
4. Keep `DB_POOL_MAX` within the database connection budget across all processes. Each API and worker process defaults to eight connections. Leave headroom for migrations and operations. The API bounds concurrent database work and queues up to 256 waiting requests for up to eight seconds. Excess requests receive `503 DB_BUSY` with `Retry-After`. Polls share one outstanding read per API process in 35 ms windows. SSE releases its admission slot after the initial snapshot. Support can wait for Meta outside the admission queue.

## Clean up abandoned simulations

Local runs use disposable schemas. Remote runs print a run UUID and tag idempotency keys. On an error, SIGINT or SIGTERM the simulator stops scoring and checks the current state of its own orders. It requests cancellation before pickup and completes a simulated pickup only with the assigned test rider's credentials. These cleanup deliveries never count toward the test result. A failed trial still exits with an error.

Keep the run UUID if the report lists unresolved order IDs or unconfirmed creation indexes. A timeout can occur after the server commits an order. A forced kill or a network outage can also interrupt cleanup. Commands with `--run` list the recorded status counts and open incidents for that run, including trips that are ineligible for cleanup.

In the **evaluation API container shell**, preview candidates with the command below. This is a local operator command and has no public HTTP endpoint.

```sh
node dist/scripts/cleanup.js
```

Review the run, customer, restaurant and count. Only matching fixture orders unchanged for at least an hour are eligible. Burst fixtures use a separate `tomato-sim-burst` key prefix. Cleanup verifies the destination against the index encoded in the key and groups results by run, customer and restaurant. Active worker leases, pending or accepted offers, assignments, picked-up orders and terminal orders are excluded. For a verified test run, preview the selection and then apply it.

```sh
node dist/scripts/cleanup.js --run RUN_UUID
node dist/scripts/cleanup.js --run RUN_UUID --apply
```

### Recover picked-up test orders

Only use this separate mode on an isolated evaluator deployment with `ENABLE_EVAL_HOOKS=true` after confirming the simulation has stopped. Supply the exact UUID from the failed run. Start with the first command and review the eligible IDs. The second command records those eligible synthetic trips as DELIVERED, releases their route slots and closes the associated offline incidents. Use the first command again to verify the remaining counts.

```sh
node dist/scripts/cleanup.js --run RUN_UUID --finish-pickups
node dist/scripts/cleanup.js --run RUN_UUID --finish-pickups --apply
```

Pickup recovery requires the simulator key, meal, price, destination, successful payment, accepted assignment and an open offline-in-transit incident. Both the order and the rider's last ping must be at least five minutes old. Eligibility is checked again under locks. Never run this against real deliveries. This mode does not cancel orders or refund payments.

### Legacy pre-pickup cleanup

Older simulations have no run tag. A blank run in the preview is a possible match only. Verify the customer and restaurant against the original simulation before applying. Skip any uncertain group. For these older orders the tool additionally requires a UUID idempotency key, READY state and at least three dispatch misses.

```sh
node dist/scripts/cleanup.js --customer CUSTOMER_UUID --restaurant RESTAURANT_UUID
node dist/scripts/cleanup.js --customer CUSTOMER_UUID --restaurant RESTAURANT_UUID --apply
```

The tool refuses unscoped writes. It rechecks each order under lock and uses normal cancellation, including mock refunds and order history. Cancellation is final. It never truncates tables or fabricates delivery events.

## Dispatch guarantees and deployment

- READY and its queue entry commit together. The worker claims due rows using short leases and `SKIP LOCKED`. Stale lease tokens cannot commit work. An unanswered offer is expired by the queue and the next attempt skips riders already tried in that round.
- Each pending or accepted offer reserves one provisioned slot. Database uniqueness protects the order, slot and current assignment even when multiple workers run. The accept transaction checks the deadline using the database clock after acquiring locks. An expired request returns `409 OFFER_EXPIRED` even before the expiry worker runs.
- A ping updates one PostGIS location row. Riders are eligible only while their last ping is younger than 60 seconds. The SSE gateway reads active order snapshots in a batch and recomputes ETA from rider-to-pickup and pickup-to-destination distances, or the remaining delivery distance after pickup.
- Deploy the image with separate `migrate`, `api`, and `worker` commands. Use HTTPS, a random `JWT_SECRET` of at least 32 characters and a managed PostgreSQL/PostGIS instance. Configure the proxy to stream SSE and allow idle connections through heartbeat intervals. Set the fixture flag and test webhook secret only on the evaluator deployment. The GitHub Actions workflow runs the integration suite and both 300-order scenarios against PostGIS.

