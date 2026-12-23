# Tomato Live

Tomato Live is a Fastify API and an asynchronous dispatch worker backed by PostgreSQL with PostGIS. OpenAPI is served at `/docs/` and `/docs/json`.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the dispatch invariants, offer timeouts, location write path and deployment layout.

## Run locally

Copy `.env.example` to `.env`. Requirements are Node.js 22+, pnpm 10, and PostgreSQL 17 or newer with PostGIS. Use Docker Compose to start the database, or set the database URLs to a compatible instance.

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
3. Send `POST /api/payments/webhook` with the event below. Set `X-Signature: t=<unix seconds>,v1=<hex>` where the hex value is HMAC-SHA256 over the timestamp, one period, and the exact raw JSON bytes, using the configured webhook secret. The simulator includes a mock payment sender. The same provider event or a second payment for the same order returns `409 PAYMENT_REPLAY`.

   ```json
   {"id":"evt-123","type":"payment.succeeded","data":{"order_id":"ORDER_UUID","amount":1200}}
   ```

4. With the restaurant token, post `{"status":"ACCEPTED"}`, then `{"status":"READY"}`, to `POST /api/orders/:id/status`. A rider posts `{"lat":12.972,"lng":77.595}` to `POST /api/riders/:id/location` every five seconds. Poll `GET /api/riders/:id/offers` for `{"offers":[{"offer_id":"...","order_id":"..."}]}`. Send `POST /api/riders/:id/offers/:offerId/accept` with the selected rider token and no body. The assigned rider can then mark the order `PICKED_UP` and `DELIVERED` through the status endpoint.
5. Follow snapshots as the owning customer.

   ```sh
   curl -N -H "Authorization: Bearer $CUSTOMER_TOKEN" http://localhost:3000/api/orders/ORDER_UUID/track
   ```

   Each `tracking` event carries the order state, assignment, latest rider coordinates and age, stale flag, estimated arrival, and the snapshot time. When several transitions occur between snapshots, the stream sends the intermediate states first as `status` events with `order_id`, `status` and `occurred_at`. Read both event types for a complete timeline. The first event is an immediate snapshot. Reconnect with the same bearer header to obtain the current state. Browser clients can use streaming `fetch` to supply the header. The stream sends heartbeat comments and closes after the final status.
6. Send `{"order_id":"ORDER_UUID","question":"Why is my order late?"}` to `POST /api/support/ask` with the owner token. Set `META_API_KEY` in the API environment to enable Meta's `muse-spark-1.3`. Set `META_MODEL` to override the default with a compatible Meta text model. The API executes the requested `get_order_facts` tool for the authorized order, returns the facts to the model for response selection, and fills the answer with current database values. When the model skips the tool or the provider is unavailable or unconfigured, the API selects the response locally.

The customer may cancel while PLACED. The owning restaurant or admin may cancel before pickup. Paid cancellations create a mock refund record and invalidate the live offer or close the assignment. API errors share the shape `{"error":{"code":"...","message":"...","request_id":"..."}}`.

## Operations and monitoring

Run `pnpm install --frozen-lockfile`, `pnpm build` and `pnpm migrate` before starting the new API and worker. The [operations migration](migrations/003_operations.sql) is additive. It uses the existing database. When upgrading an existing deployment, run the new image's `migrate` command once with the application's database URL before switching traffic. For a Northflank job using the default Docker entrypoint, the command argument is just `migrate`. The equivalent command in a shell inside the new image is `node dist/src/main.js migrate`. Check `/healthz` for readiness.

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

### Recovery, delay and GPS behavior

- **Before pickup** a rider becomes offline at 60 seconds. After another `REASSIGN_GRACE_SECONDS` (default 30), a worker archives the old acceptance, releases the slot and queues another offer. The original rider loses order access. The next attempt skips that rider.
- **After pickup** the worker keeps the assignment and opens a contact alert. The alert closes on a fresh ping or completed delivery. Workers scan in batches every five seconds. Alerts are visible inside the dashboard.
- **Delay forecasts** compare elapsed and projected total time to `DELIVERY_TARGET_MINUTES` (default 30). The model uses recent restaurant trips with similar delivery distances, current dispatch wait and live route ETA. With fewer than five comparable trips it uses documented defaults. Stale tracking yields an unknown numeric delay. This is an estimate against an operational target, not a customer promise. Support receives the forecast as grounded facts. Dashboard polling never calls Muse.
- **GPS checks** accept the existing `{lat,lng}` payload plus an optional ISO `observed_at` timestamp. Invalid coordinates return 400. Old, duplicate, out-of-order or excessively future-dated samples cannot refresh presence. A successful response with `stored:false` means the sample was ignored. Large jumps and high speed are advisory flags, retained for review without suspending the rider. The first measured point initializes the movement baseline.

## Dispatch bonuses

Apply migration 003 before enabling the new operations features. Deploy the API and worker from the same revision and keep `DISPATCH_RADIUS_METERS` identical on both (default 5000).

### Shared delivery routes

The worker can reserve a second slot before pickup when both orders share a restaurant and the extra distance fits the current limits. It keeps the nearest eligible rider first. A rider with capacity one always gets a solo route. Routes have at most two concurrent orders even if the rider has a higher carrying capacity.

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
```

Set `TEST_DATABASE_URL` to a disposable or development database with PostGIS and schema-creation permissions. The integration suite and local simulator create uniquely named schemas and remove them afterward. The simulator uses HTTP, two concurrent workers and signed payment events. It opens an SSE stream for every order and checks each status sequence, movement, ETA change and terminal event. It measures ping latency, movement delivery time and time from READY to both first offer and rider acceptance. The database audit checks assignment and payment counts, historical rider slot occupancy and an empty dispatch backlog. Orders arrive throughout the run and riders complete deliveries to recycle capacity.

The simulator defaults to 200 orders and 100 riders. Omitting `--local` exercises an existing evaluator deployment through its HTTP API. Set `TOMATO_BASE_URL` in that mode. The direct database audit runs in local mode.

For a deployed evaluation environment, run `pnpm build` and then use the following command with your API origin.

```sh
TOMATO_BASE_URL=https://your-api.example PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test pnpm simulate --orders 300 --riders 100 --seconds 120
```

The 120-second scenario spreads 300 orders over the first 100 seconds. Payment and the initial PLACED tracking snapshot run concurrently. Both must succeed before restaurant acceptance. Each rider sends a location every five seconds. While orders await assignment, 100 riders stagger offer checks at 1.25-second intervals per rider, including request time. Larger fleets slow the cadence to target at most 80 polls per second in aggregate. After pickup, riders check for an outstanding second offer and pause empty polls until delivery. HTTPS hosts supporting HTTP/2 use separate connections for order updates, offer polls, location writes and tracking. Local runs use separate API and worker database pools as in the two-service deployment.

Each delivery waits 11 seconds after pickup confirmation. Only successful delivery responses received by the deadline count. The simulator prints progress every 15 seconds and reports the last pickup and delivery times relative to the scenario start. Client-side READY timings start when the restaurant sends the request and include network time. The additional local database audit measures from the stored READY timestamp. Tracking checks may finish after the delivery deadline.

A failed run can leave READY orders seeking riders or picked-up orders awaiting delivery. To isolate a rerun, set `--lat` and `--lng` to a pickup point outside the previous dispatch radius. This changes only the simulated coordinates.

## Deploy to Vercel

Import the GitHub repository in the Vercel dashboard with the repository root as the project directory. Use the Fastify preset and leave the build and output-directory overrides empty. Select Node.js 22.x to match the worker image. `src/index.ts` serves the existing API routes, and `vercel.json` starts one 1 GiB dispatch Daemon from the root Dockerfile. Both run in Singapore (`sin1`), where the evaluator's Neon database is hosted.

In **Settings → Environment Variables**, add these values for **Production**.

| Variable | Value |
| --- | --- |
| `DATABASE_URL` | Neon application connection string with TLS parameters |
| `JWT_SECRET` | A fresh secret of at least 32 characters, generated with `openssl rand -hex 32` |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` for the evaluator |
| `ENABLE_EVAL_HOOKS` | `true` on the isolated evaluator deployment |
| `META_API_KEY` | Your Meta Model API key |
| `META_MODEL` | `muse-spark-1.3` |

Apply `pnpm build && pnpm migrate` locally before the first deployment to a fresh Neon database. Set the migration process's `DATABASE_URL` to Neon's direct connection string for that run. Check that the database has all three migrations. Use the dashboard's **Production** deployment and give the evaluator a public URL. The [Daemon](https://vercel.com/docs/daemons) starts on Production and is subject to the Hobby plan's monthly quotas. Tracking clients can reconnect for a fresh snapshot when an SSE connection reaches the [Function duration limit](https://vercel.com/docs/functions/configuring-functions/duration).

Check `/healthz` and `/docs/` on the live URL, confirm the `dispatch` Daemon has one running instance, and run the evaluator scenario from your terminal:

```sh
pnpm build
TOMATO_BASE_URL=https://your-project.vercel.app \
  PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test \
  pnpm simulate --orders 300 --riders 100 --seconds 120
```

## Dispatch guarantees and deployment

- READY and its queue entry commit together. The worker claims due rows using short leases and `SKIP LOCKED`. Stale lease tokens cannot commit work. An unanswered offer is expired by the queue and the next attempt skips riders already tried in that round.
- Each pending or accepted offer reserves one provisioned slot. Database uniqueness protects the order, slot and current assignment even when multiple workers run. The accept transaction checks the deadline using the database clock after acquiring locks. An expired request returns `409 OFFER_EXPIRED` even before the expiry worker runs.
- A ping updates one PostGIS location row. Riders are eligible only while their last ping is younger than 60 seconds. The SSE gateway reads active order snapshots in a batch and recomputes ETA from rider-to-pickup and pickup-to-destination distances, or the remaining delivery distance after pickup.
- Deploy the image with separate `migrate`, `api`, and `worker` commands. Use HTTPS, a random `JWT_SECRET` of at least 32 characters and a managed PostgreSQL/PostGIS instance. Configure the proxy to stream SSE and allow idle connections through heartbeat intervals. Set the fixture flag and test webhook secret only on the evaluator deployment. The GitHub Actions workflow runs the integration suite and the 300-order simulator against PostGIS.

