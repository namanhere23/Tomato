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

## Verify

```sh
pnpm test
pnpm simulate --local
pnpm simulate --local --orders 300 --riders 100 --seconds 120
```

Set `TEST_DATABASE_URL` to a disposable or development database with PostGIS and schema-creation permissions. The integration suite and local simulator create uniquely named schemas and remove them afterward. The simulator uses HTTP, two concurrent workers and signed payment events. It opens an SSE stream for every order and checks each status sequence, movement, ETA change and terminal event. It measures ping latency, movement delivery time and time from READY to both first offer and rider acceptance. The database audit checks assignment and payment counts, historical rider slot occupancy and an empty dispatch backlog. Orders arrive throughout the run and riders complete deliveries to recycle capacity.

The simulator defaults to 200 orders and 100 riders. Omitting `--local` exercises an existing evaluator deployment through its HTTP API. Set `TOMATO_BASE_URL` in that mode. The direct database audit runs in local mode.

## Dispatch guarantees and deployment

- READY and its queue entry commit together. The worker claims due rows using short leases and `SKIP LOCKED`. Stale lease tokens cannot commit work. An unanswered offer is expired by the queue and the next attempt skips riders already tried in that round.
- Each pending or accepted offer reserves one provisioned slot. Database uniqueness protects the order, slot and historical assignment even when multiple workers run. The accept transaction checks the deadline using the database clock after acquiring locks. An expired request returns `409 OFFER_EXPIRED` even before the expiry worker runs.
- A ping updates one PostGIS location row. Riders are eligible only while their last ping is younger than 60 seconds. The SSE gateway reads active order snapshots in a batch and recomputes ETA from rider-to-pickup and pickup-to-destination distances, or the remaining delivery distance after pickup.
- Deploy the image with separate `migrate`, `api`, and `worker` commands. Use HTTPS, a random `JWT_SECRET` of at least 32 characters and a managed PostgreSQL/PostGIS instance. Configure the proxy to stream SSE and allow idle connections through heartbeat intervals. Set the fixture flag and test webhook secret only on the evaluator deployment. The GitHub Actions workflow runs the integration suite and the 300-order simulator against PostGIS.

