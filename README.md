# EVER Integration Layer

A working prototype of a retail integration layer. It takes sales, stock movements and price changes from three branch POS (Point of Sale) systems and posts them to an ERP (Enterprise Resource Planning) system. Duplicates are posted once, outages are retried, and each day ends with a reconciliation check.

Built for a Systems Integration (INTE 301) case study on EVER Supermarket's Sucat, Zapote and 4th Estate branches and SAP Business One.

## What it does

- API (Application Programming Interface) gateway with OAuth 2.0 client credentials per branch, a rate limit and input checks
- Queue with exponential backoff (5 seconds up to 30 minutes), a circuit breaker and a dead-letter queue
- Weighed-item barcode parsing and a 12:00 AM business-day cutoff
- Dashboard that runs each test case by hand
- 16 end-to-end checks covering 7 case-study test cases (`npm test`)

## Stack

Node.js 20, no outside packages. The ERP side is a mock of the SAP Business One Service Layer. The production design in the case study uses MuleSoft Anypoint, and this prototype runs the same flows so they can be tested without a MuleSoft licence.

## Run it

    npm start        # http://localhost:3000
    npm test         # 16 end-to-end checks, starts its own server

Environment variables: `PORT`, `RETRY_SCALE` (1 is the real retry schedule, default 0.1 runs ten times faster), `RATE_LIMIT` (requests per minute per client, default 600).

## What is in one process

| Part | Where | What it does |
|---|---|---|
| API gateway | `/oauth/token`, `/v1/*` | OAuth 2.0 client credentials per branch agent, rate limit, input validation |
| Queue and worker | in memory | Retry with exponential backoff (5s, 30s, 2m, 10m, 30m), circuit breaker, dead-letter queue, review queue |
| Transformation | `transformSale` | Legacy SKU to ERP item code, weighed-item barcode parsing, 12:00 AM business-day cutoff |
| Mock ERP | `/sap/b1s/v1/*` | Stand-in for the SAP Business One Service Layer: Invoices, InventoryPostings, Items, Login |
| Simulator | `/sim/*` | Plays the branch sync agents and the ERP team so each test case can be run from the dashboard |
| Dashboard | `/` | Dark app with seven views: Overview, Messages, Dead-letter (retry or discard), Review (accept a mapping, reject, or pick a business day), Reconciliation (branch file against ERP, with reasons for the gap), Price changes (pending or applied), Test cases (run each case, set the mock ERP to Up, Flaky or Down, expire its session) |

State lives in memory and resets when the process restarts.

## Gateway routes

All `/v1` routes need `Authorization: Bearer <token>`. Get a token with `POST /oauth/token` and a JSON body of `grant_type`, `client_id`, `client_secret`.

| Route | Who | Purpose |
|---|---|---|
| `POST /v1/sales` | branch agent | Batch of sales, flow F1. Returns 202 with a status per sale: accepted, duplicate, or rejected |
| `POST /v1/stock-movements` | branch agent | Receipts, transfers, adjustments, flow F2 |
| `POST /v1/prices` | ERP | Approve a price change, flow F3. Optional `starts_on` (YYYY-MM-DD, Philippine date) keeps it pending until that day |
| `GET /v1/price-updates` and `POST /v1/price-updates/:id/ack` | branch agent | Fetch pending price changes and acknowledge them |
| `POST /v1/reconciliation` | branch agent | End-of-day file as JSON rows or CSV text, flow F6. Returns variance and a status of OK or FLAG |

Demo credentials (change them with `SECRET_SUCAT`, `SECRET_ZAPOTE`, `SECRET_4TH`, `SECRET_ADMIN`):

| Client | Secret |
|---|---|
| `agent-sucat` | `sucat-demo-secret` |
| `agent-zapote` | `zapote-demo-secret` |
| `agent-4thestate` | `4thestate-demo-secret` |
| `erp-admin` | `erp-demo-secret` |

A sale looks like this:

    {
      "sales": [{
        "terminal": "POS18-S311",
        "invoice_no": "00-123456",
        "pos_transaction_no": "00-123457",
        "timestamp": "2026-11-15T03:20:00Z",
        "tender_type": "Credit Card",
        "approval_code": "482913",
        "lines": [ { "sku": "MLK-0100", "qty": 2 }, { "barcode": "2000042135003" } ]
      }]
    }

The idempotency key is the branch, terminal and invoice number. A weighed-item barcode is 13 digits starting with 2: item code (6 digits), price in centavos (5 digits), check digit. The layer divides the price by the current price per kilo to get the weight.

## Test cases covered

| Case | Check |
|---|---|
| TC1 | Barcode price 135.00 at 450.00 per kilo deducts 0.30 kg from the earliest-expiry batch |
| TC2 | Same invoice sent 3 times posts once, 2 duplicates acknowledged |
| TC3 | 500 sales buffered in an outage arrive once each, all within 5 minutes |
| TC4 | A price change is acknowledged by all 3 branches, and a future-dated change stays pending |
| TC5 | An unknown POS code waits in the review queue with a suggested mapping. Accepting it posts the sale and remembers the mapping. Rejecting ends it without posting |
| TC6 | Sales within a minute of 12:00 AM are held in the review queue until a person picks the business day. The chosen day becomes the ERP document date |
| TC7 | A debit sale labelled "Credit Card" keeps its approval code, and reconciliation matches on it |

The suite also checks gateway sign-in, input validation, reconciliation variance, ERP session expiry with one re-login, the circuit breaker, the dead-letter queue with retry, retry all and discard, and the reconciliation breakdown that lists sales still waiting in the queue.

## Operator routes used by the dashboard

| Route | Purpose |
|---|---|
| `GET /api/state` | Counts, messages, queues, prices, ERP status |
| `GET /api/reconciliation?branch=SUCAT&date=2026-11-23` | Branch file total, ERP posted total, difference, and why each missing sale is not posted |
| `POST /api/messages/:id/decide` | Review queue decision: `{"action":"accept-mapping"}`, `{"action":"reject"}`, or `{"action":"use-day","day":"2026-11-23"}` |
| `POST /api/messages/:id/replay` and `/discard` | Retry or discard a dead-letter message |
| `POST /api/dlq/retry-all` | Requeue every dead-letter message |
| `POST /sim/run/:case`, `/sim/erp`, `/sim/reset`, `/sim/price` | Simulator controls |

## What is simulated

- The ERP is a mock with six items and three branches. It has no real SAP behavior beyond the document shapes used here.
- The queue is in memory. A production build would use a durable broker.
- The SFTP end-of-day file is sent as an HTTPS upload to `/v1/reconciliation`.
- Loyalty, supplier ordering, and Maya, GCash and card payments are outside this prototype.
