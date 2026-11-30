# Cohort Insights API

Backend service for ingesting documents, processing them through a two-stage async pipeline (`queued -> processing -> enriching -> completed | failed`), handling in-place content updates without stale or mixed-version reads, and resolving external CMS identifiers through an indexed crosswalk.

## Running Locally

Start the API, MongoDB, and Redis together:

```bash
docker compose up --build
```

The service listens on `http://localhost:8000` (interactive docs at `http://localhost:8000/docs`).

Environment variables are documented in `.env.example`. Compose defaults work out of the box without creating a `.env` file, and you can override any setting (for example stage timings, failure probabilities, retry counts, or `PARTNER_API_KEY`) via environment variables.

## Project Layout

```text
app/
  api/            FastAPI routers (documents, users, health)
  db/             MongoDB (Motor) and Redis client setup + index definitions
  models/         Domain enums/helpers and Pydantic request/response schemas
  repositories/   MongoDB queries and compare-and-swap (CAS) state updates
  services/       Document service, rate limiter, content cache, worker pool
  config.py       Environment-based configuration
  dependencies.py Caller identity and service DI providers
  logging_config.py JSON log formatting
  main.py         FastAPI app factory and lifespan startup/shutdown
tests/            Integration and concurrency tests (pytest + httpx.AsyncClient)
```

## API Overview

| Method & Path | Purpose | Auth / Scoping | Status Codes |
|---|---|---|---|
| `POST /documents` | Submit a document or replay an existing `client_doc_ref` | `body.user_id` (if `X-User-Id` is sent, it must match) | `201`, `200`, `403`, `409`, `422`, `429` |
| `PATCH /documents/{document_id}` | Replace `content` in place and reprocess from scratch | `X-User-Id` must own the document | `200`, `401`, `404`, `409`, `422`, `429` |
| `GET /documents/{document_id}` | Poll stage progress, derived outputs, and freshness | `X-User-Id` must own the document | `200`, `401`, `404` |
| `GET /users/{user_id}/documents` | List user documents newest first (`page`, `page_size`, `status`) | `X-User-Id` must match `user_id` | `200`, `401`, `404`, `422` |
| `GET /documents/by-ref/{client_doc_ref}` | Lookup by external partner reference | `X-User-Id` (owner) or `X-Partner-Key` | `200`, `401`, `404` |
| `GET /health` | Check MongoDB, Redis, and worker pool status | Open | `200`, `503` |

### Ownership and Auth Assumptions

Because this service sits behind an API gateway or internal caller rather than implementing a full OAuth flow, user requests carry an `X-User-Id` header and partner CMS lookups on `/documents/by-ref/{client_doc_ref}` can authenticate with `X-Partner-Key`. Requests without valid caller credentials fail with `401`, so there are no open unauthenticated lookups by ID.

When a user requests or patches a document they do not own (or lists another user's documents), the API returns `404 Not Found` rather than `403 Forbidden`. Returning `404` avoids confirming whether a given `document_id`, `client_doc_ref`, or `user_id` exists in the system. Invalid ObjectId path values also return `404` instead of bubbling `InvalidId` errors.

### Example Requests

```bash
# Submit
curl -s -X POST http://localhost:8000/documents \
  -H "Content-Type: application/json" \
  -d '{"user_id":"alice","title":"Q4 Retention","content":"Enterprise cohort retention rose 12% in Q4.","client_doc_ref":"cms-1042"}'

# Poll as owner
curl -s http://localhost:8000/documents/<document_id> -H "X-User-Id: alice"

# Update in place (optional optimistic concurrency token)
curl -s -X PATCH http://localhost:8000/documents/<document_id> \
  -H "X-User-Id: alice" -H "Content-Type: application/json" \
  -d '{"content":"Enterprise cohort retention rose 18% after onboarding changes.","expected_version":1}'

# Partner lookup by external ref
curl -s http://localhost:8000/documents/by-ref/cms-1042 \
  -H "X-Partner-Key: partner-secret-key-change-me"
```

## MongoDB Indexes

`MongoManager.ensure_indexes` creates the following indexes on the `documents` collection at startup:

- `uq_client_doc_ref`: `{ client_doc_ref: 1 }` with `unique=True` and `partialFilterExpression={"client_doc_ref": {"$type": "string"}}`. `GET /documents/by-ref/{client_doc_ref}` resolves through this index (`IXSCAN`) rather than a collection scan, while documents without `client_doc_ref` are excluded from the unique constraint.
- `ix_user_created_desc`: `{ user_id: 1, created_at: -1, _id: -1 }` for newest-first paginated listing.
- `ix_user_status_created_desc`: `{ user_id: 1, status: 1, created_at: -1, _id: -1 }` for status-filtered user listing and the MongoDB fallback active-job count when Redis is down.
- `ix_content_hash`: `{ content_hash: 1 }` for content-hash queries and debugging.
- `ix_status_updated_at`: `{ status: 1, updated_at: 1 }` for the background recovery sweeper.

## Crosswalk (`client_doc_ref`) Repeat Submissions

The partner CMS may retry submissions or deliver duplicate requests out of order:

1. Same `user_id`, same `title`, and identical `content_hash`: treated as an idempotent retry. Returns `200 OK` with the existing `document_id` and status without charging the rate limiter or queuing another job.
2. Same `user_id` with different content (or title): rejected with `409 Conflict` pointing to `PATCH /documents/{document_id}`. Accepting a repeat `POST` as an implicit overwrite would silently clobber newer data if an earlier retry arrived out of order.
3. Different `user_id` reusing an existing `client_doc_ref`: rejected with `409 Conflict` without exposing the owning user or document ID.
4. Concurrent duplicate `POST` race: caught via `DuplicateKeyError` on `uq_client_doc_ref`, reconciled against the winning document with the same rules, and any speculatively acquired rate-limit slot for the losing request is released immediately.

## Schema & Staleness Design

Each document carries root-level content provenance: `content_version` (integer starting at `1`, incremented atomically on every `PATCH`), `content_hash` (SHA-256 of `content`), and `active_run_id` (a fresh UUID generated on submission and rotated on every `PATCH`). Inside the document, `stages.processing` and `stages.enriching` each store their own `status`, `version`, `content_hash`, `attempts`, `error`, and `result`. When stage 1 or stage 2 finishes, its `result` subdocument embeds the exact `(content_version, content_hash)` that produced it.

This makes mismatched summary, tags, and content versions unobservable to callers through three mechanisms working together:

1. **Atomic invalidation on `PATCH`**: Updating a document executes a single MongoDB `find_one_and_update`, which is atomic at the document level. In that one write, `content` and `content_hash` are replaced, `content_version` is incremented (`v -> v + 1`), `active_run_id` is rotated, `status` becomes `queued` (or `completed` on a cache hit for the new content), and both `stages.processing` and `stages.enriching` are reset with `result = None`. A reader polling right after `PATCH` can never observe old `v1` results alongside `v2` content, and cannot see `v2` summary mixed with `v1` tags.
2. **Database-level CAS fencing on workers**: Workers capture `(content_version, content_hash, active_run_id)` when claiming a stage. Every write back to MongoDB (`complete_stage_processing`, `complete_stage_enriching`, `mark_stage_retry_attempt`, `fail_stage_permanently`) includes those captured values in its update filter. `complete_stage_enriching` also requires `stages.processing.status == "completed"` and `stages.processing.result.content_version == content_version` in the same filter. If a `PATCH` lands while a `v1` worker is sleeping or retrying, `content_version` and `active_run_id` have already changed, so the late `v1` write matches zero documents and is dropped cleanly.
3. **Self-verifying read projection**: `serialize_document` never relies on a standalone boolean flag. It compares `summary.content_version` and `summary.content_hash` against the document's current `(content_version, content_hash)`, and only returns `tags` when `summary` is valid and `tags` matches the exact same version and hash. The response's `freshness` object (`current_content_version`, `summary_version`, `tags_version`, `is_current`, `is_stale`, `reason`) is derived directly from those comparisons.

Partial failures preserve prior work cleanly: if `enriching` fails after its exponential-backoff retries, `stages.processing` stays `completed` with its summary intact while `stages.enriching` becomes `failed` with a structured `error` object, without extra top-level error flags. Callers can also pass `expected_version` on `PATCH` for optimistic concurrency control (`409 Conflict` if another `PATCH` won first).

## At 100×

If one tenant accumulates 500K documents while overall submission QPS increases 100×, the system runs into index working-set skew, shard hot-spotting, Redis counter contention, and linear pagination scans.

With `ix_user_created_desc` and `ix_user_status_created_desc`, a single user with 500K documents collapses `user_id` selectivity. Queries for that user traverse a massive contiguous B-tree range, bloating the WiredTiger index working set and evicting index pages belonging to smaller tenants. Every insert and pipeline status transition on those documents also amplifies write I/O across five secondary indexes, and `count_documents` for `total` degrades from fast index-prefix counts into slow range scans.

Sharding horizontally on `{ user_id: 1 }` alone would fail because all 500K documents and all read/write traffic for that tenant would map to one unsplittable jumbo chunk on a single shard. Instead, the `documents` collection should be sharded on `{ user_id: 1, _id: 1 }`. Typical users remain localized for targeted queries, while MongoDB's balancer can split the 500K-document user across multiple shards by monotonic `_id` range. Because MongoDB only enforces unique indexes on the shard key prefix, `uq_client_doc_ref` cannot stay on a `{ user_id: 1, _id: 1 }` sharded collection; at 100× scale I would move `client_doc_ref -> document_id` into a separate `document_crosswalk` collection sharded on `{ client_doc_ref: "hashed" }` (with a unique index on `client_doc_ref`) so external lookups remain single-shard.

The current Redis concurrency limiter uses per-user `INCR`/`DECR` Lua counters (`ratelimit:user:{user_id}:active_jobs`). At 100× submit QPS, bursty submissions from the whale tenant concentrate writes on one Redis Cluster slot, and best-effort `DECR` on terminal state transitions can drift if a worker crashes mid-flight. I would keep the `{user_id}` hash tag for cluster slot locality, put a sliding-window or token-bucket rate limiter in front of the concurrency check to shed burst load before touching MongoDB, and reconcile active counts from durable stream acknowledgements plus a periodic MongoDB-to-Redis sync. Note that if Redis recovers after an outage today, jobs created during the outage will not be reflected in Redis until they finish or are reconciled.

Skip/limit pagination breaks down completely at 500K documents: `skip(490000)` forces MongoDB to walk and discard 490,000 index keys in linear time, and new inserts shift page boundaries while a user paginates. I would switch `GET /users/{user_id}/documents` to keyset (cursor) pagination over `(created_at, _id)` using an opaque base64 cursor against `ix_user_created_desc`, fetching `page_size + 1` rows to compute `has_next` in constant time and dropping exact `total` counts.

## Redis Concerns & Graceful Degradation

Redis handles two separate concerns with independent keys and TTLs:
- Concurrency limiting (`ratelimit:user:{user_id}:active_jobs`, 1h TTL): atomic Lua check-and-increment on entry into `{queued, processing, enriching}` and decrement on exit to `completed` or `failed`. Falls back to `MongoDB.count_documents` using `ix_user_status_created_desc` if Redis is unreachable.
- Content cache (`cache:content:v1:{content_hash}`, 24h TTL): keyed by `content_hash`, never by `document_id`, so `PATCH` never inherits stale results for old content. Falls back to normal pipeline execution if Redis is unreachable.

`GET /health` returns `200` with `"status": "degraded"` when Redis is down and MongoDB is up, and `503` when MongoDB is unreachable.

## Tests

Run the suite locally (requires dependencies from `requirements.txt`):

```bash
pytest -v
```

Or inside Docker:

```bash
docker compose run --rm api pytest -v
```

## What I Would Improve With More Time

- Move from the in-process `asyncio.Queue` + sweeper to a dedicated distributed queue (Redis Streams consumer groups or Celery/Dramatiq) so API servers and pipeline workers scale independently.
- Drive Redis active-job reconciliation and cache invalidation from MongoDB Change Streams instead of periodic polling.
- Replace header-based caller identity with signed JWTs and per-partner credentials, and switch user listing from `page`/`page_size` to cursor pagination.
- Add OpenTelemetry tracing and Prometheus histograms for stage latency, retry counts, CAS conflicts, and cache hit rate.
