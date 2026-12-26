# CLAUDE.md

## Project Overview

Blob Indexer — a Go backend that indexes Ethereum blob transactions (EIP-4844) across multiple networks and serves them via REST APIs. The indexer and API are separate binaries sharing the same PostgreSQL database.

## Build & Run

```bash
make build          # Build both binaries → ./blob-indexer-api + ./blob-indexer
make build-api      # Build API server only
make build-indexer  # Build indexer only
make build-migrate  # Build migration runner only
make run-api        # Build and run API server
make run-indexer    # Build and run indexer
make test           # Run all tests
make docker-build   # Build both Docker images
make swagger        # Generate local Swagger docs (ignored by Git)
make seed-data      # Seed test data via cmd/testdata
make db-migrate     # Run database migrations
make db-rollback    # Rollback one migration
```

## Architecture

Two separate binaries:
- **API server** (`cmd/api/main.go`): HTTP server serving REST endpoints. Reads blob data and indexer status from PostgreSQL.
- **Indexer** (`cmd/indexer/main.go`): Connects to Ethereum RPC nodes, indexes blob transactions, writes to PostgreSQL.

The indexer runs resumable startup jobs over already-indexed history alongside live indexing: the fine chart rollup backfill, the `/records` streak rebuild, the priority fee backfill (`internal/indexer/priority_fees.go`), which refetches blocks whose blob rows predate migration 000015 and fills `priority_fee_per_gas` and its caps in place without deleting anything, and the block builder backfill (`internal/indexer/builder_backfill.go`), which refetches blocks with no `block_builders` row (history predating migration 000017), inserts the row with `candidate_snapshot=false` and NULL aggregates via `ON CONFLICT DO NOTHING` so a live write always wins, and fills those blocks' `blobs.tx_index` in the same transaction. It walks newest first, from the indexed tip down toward the network's `start_block` in 2000-block windows, so the 1h/24h/7d/30d windows `/builders` serves fill before older history; it can start at the tip without searching for the gap because live indexing writes the builder row in the same transaction as the block and reorg cleanups delete both together. Its checkpoint is a floor (`block_builder_backfill_floor` in `indexer_metadata`: every indexed block from it to the tip has a row, advanced only over a contiguous run of windows verified complete), and a restart resumes just below it, never re-listing the blocks the live path wrote above. The oldest-first checkpoint earlier releases kept (`block_builder_backfill_block`) means the opposite and is deleted on every start, so a failed delete is retried. It runs after the builder relabel pass (one distinct scan of `block_builders` plus one batched `UPDATE ... FROM (VALUES ...)` per 500 changed pairs, never one statement per pair) and never touches `blob_inclusion_candidates` or `first_seen_at`. The versioned hash backfill (`internal/indexer/versioned_hashes.go`) does the same as the fee backfill for `versioned_hash` on rows predating migration 000007, matching rows by `blob_index` as well as transaction because one transaction carries several blobs; its checkpoint (`versioned_hash_backfill_block`) promises that no row at or below it lacks a hash, which the archive audit relies on, and it is gated by `indexer.versioned_hash_backfill_enabled` / `indexer.versioned_hash_backfill_pause`. Gate and throttle the fee backfill with `indexer.priority_fee_backfill_enabled` / `indexer.priority_fee_backfill_pause`, and the builder backfill with `indexer.builder_backfill_enabled` / `indexer.builder_backfill_pause`.

Live blocks are fetched by parallel workers and can commit out of order, which would let block N's pending-pool snapshot blame N's builder for transactions block N-1 included. `internal/indexer/commit_order.go` keeps the snapshot honest: every producer queues blocks through `enqueueBlock` (never a bare send on `blockTaskCh`), a live block waits up to 5s for in-flight blocks in its window before opening its transaction, and the snapshot is taken only when every block in the window below it (the candidate liveness window in slots, plus one, floored at the network's earliest indexed block so LATEST-style starts need no parsing) is already in `indexed_blocks`; otherwise the block stores its builder with `candidate_snapshot=false`. `repairIncludedCandidates` runs once on every start regardless of maintenance settings and first on every maintenance tick; a failed repair holds back the `blob_replacements` and candidate-detail prunes for that tick so its evidence survives. It deletes any candidate row whose tx, or any later same-nonce fee bump reached by following the `blob_replacements` chain, was confirmed in a lower block, and recomputes the affected `block_builders` aggregates from the remaining rows (remaining rows keep their reason; a `nonce_gap` is not reclassified).

When the blob-list artifact changes a name, `internal/attribution` stores the claims and `blob_users` in one short transaction, then relabels `blobs` in pages of 250 rows, each its own transaction under the indexer's `dbWriteMu` (`internal/attribution/relabel.go`). Never relabel in one transaction: a popular sender has millions of rows, and the locks it holds stall every live block. The queue `blob_list_relabel_pending` in `indexer_metadata` is the only record of unfinished addresses, since the claims are already stored. Relabel pages set `blob_indexer.relabeling` (migration 000023), which turns off the triggers behind `blob_user_stats` and `blob_chart_rollups`, so the page must bring both up to date itself. New claims are published under `dbWriteMu`, and `insertBlockData` and `insertPendingBlobs` resolve labels again under it, so nothing fetched before a claim change can commit an old name behind the walk. Do not roll the indexer back past this while the queue is non-empty: older versions ignore it and see no claim change, so the remaining blobs keep their old names, and the sender being relabeled keeps old labels in both aggregates, until you roll forward. Stop the indexer before running `000023.down.sql`: a running one keeps relabeling with the triggers back on.

Both share the same database. Production deployments run migrations with the dedicated migration runner: Helm uses a pre-install/pre-upgrade hook for external databases and init containers when the chart owns PostgreSQL. Runtime binaries only run migrations when `database.run_migrations: true` is explicitly configured, which is intended for local development.

### Key Packages

| Package | Path | Purpose |
|---------|------|---------|
| config | `internal/config/` | Viper-based config loading (YAML + env vars) |
| api | `internal/api/` | Chi HTTP router, handlers, middleware, rate limiting |
| db | `internal/db/` | PostgreSQL connection, migrations, models |
| indexer | `internal/indexer/` | Core block/blob indexing engine (one per network) |
| ethereum | `internal/ethereum/` | go-ethereum client wrapper (HTTP + WebSocket) |
| attribution | `internal/attribution/` | Maps sender addresses to known rollup names |
| builders | `internal/builders/` | Resolves a block's builder key/name from header extra data and fee recipient (registry + deterministic fallbacks; keys are API-pinned, changes trigger the relabel pass) |
| mcpserver | `internal/mcpserver/` | Permissioned MCP server (API-key auth, per-key tool allowlists and rate limits) whose tools loop back into the public REST routes in-process |
| logger | `internal/logger/` | Zap-based structured JSON logging |

### Database

- PostgreSQL with golang-migrate (migrations in `internal/db/migrations/`)
- Migrations run via `cmd/migrate`, `make db-migrate`, Helm-managed migration containers, or local `database.run_migrations: true`
- Migration authoring rules (fast DDL-only files, no explicit transaction control, idempotent, heavy backfills chunked outside schema migrations): see `internal/db/migrations/README.md`. A dirty schema left by a killed migration run is auto-recovered by `db.RunMigrations` when verifiably safe.
- Key tables: `blobs` (confirmed only), `mempool_blobs` (pending; UNLOGGED, reconstructible from the node's mempool), `blob_replacements` (fee-bump eviction log; LOGGED, pruned after ~a week), `blob_block_streaks` (maximal runs of full/above-target blocks powering `/records`; trigger-maintained, rebuildable from `block_metrics`), `block_builders` (per-block builder identity + proposer-payment heuristic + permanent pending-pool snapshot aggregates; live blocks only get snapshots), `blob_inclusion_candidates` (per-tx detail of pending blob txs a live block did not include, with an eligibility reason; LOGGED, pruned after `indexer.candidate_retention`), `networks`, `blob_users`, `indexer_metadata`, `indexed_blocks`, `block_metrics`
- Connection pooling: 25 max open, 10 idle. Every pooled connection runs with `jit = off` (`internal/db/db.go` session settings): JIT compilation costs seconds per builder/chart aggregate on the production database and never pays back inside the API's 5s budget

### API Routes

Canonical routes are under `/api/v1`. Legacy `/api/*` paths redirect to `/api/v1/*`. Network selected via `?network=` query param (name or chain ID).

- `/api/v1/ws` — WebSocket updates
- `/api/v1/networks`, `/api/v1/networks/{chainId}` — network listing and status
- `/api/v1/blob/latest`, `/api/v1/blob/mempool`, `/api/v1/blob/pricing`, `/api/v1/blob/replacements`, `/api/v1/blob/by-hash/{versionedHash}`, `/api/v1/blob/{txHash}` — blob queries
- `/api/v1/blob/{txHash}/inclusion` — the transaction's inclusion timeline: `first_seen_at`/`time_to_inclusion_ms`, the `included` block (builder + blob occupancy; null while pending), `window` (blocks waited through and how many took a pending-pool snapshot), and `skipped` — the blocks that recorded the tx in `blob_inclusion_candidates` and left it out, oldest first, with builder, occupancy, `waited_ms` and `reason`. Served by `idx_blob_inclusion_candidates_chain_tx_block` (migration 000018); the list is capped at 500 newest entries (`skipped_truncated`) while `skipped_blocks`/`eligible_skipped_blocks` count everything retained; the handler is three reads (blob, summary, one UNION of skipped blocks + the included block)
- `/api/v1/block/{number}` — single indexed block with its blobs, pricing and `builder` (shared fields match the WebSocket `new_block` payload), plus a REST-only `candidates` list from `blob_inclusion_candidates`
- `/api/v1/users` — top blob users
- `/api/v1/entities/{key}` — attributed entity detail (aggregates + per-address breakdown; key shared with `/charts/attribution-usage` shares). `/blob/latest` and `/blob/mempool` accept `entity={key}` to filter across the entity's addresses
- `/api/v1/builders`, `/api/v1/builders/{key}` — block-builder leaderboard and detail over a bounded window (`range` in `1h|24h|7d|30d`, default `24h`; `all` rejected). Reads `block_builders` joined to `block_metrics` and `blobs`; the detail adds per-entity `users` (with `inclusion_index`), `skipped` (eligible `blob_inclusion_candidates`, grouped by the same address-first rule as `/users?group=entity`) with `skipped_detail_from` marking where the pruned detail starts inside the window, and `recent_blocks`, and 404s when the key has no blocks in range. `block_metrics` is joined by block number, so the leaderboard, detail aggregate and builder-share chart queries also apply the window's timestamp bound to that join to keep it on `idx_block_metrics_chain_timestamp_cover` (the LIMIT-driven `recent_blocks` query joins by primary key alone). The per-transaction reads of `blobs` (tips, first_seen_at, sender attribution) are index-only scans of `idx_blobs_chain_timestamp_builder_cover` (migration 000019); reading any blobs column outside its INCLUDE list reintroduces a heap fetch per blob row and the 7d/30d timeouts. The EXPLAIN integration test enforces both. The window aggregates (leaderboard, detail aggregate/users/skipped, builder-share) run through `withoutNestedLoops` (`internal/api/planner_guard.go`, a read-only transaction with `SET LOCAL enable_nestloop = off`): with no timestamp-led index the planner estimates any window newer than the last ANALYZE at one row and nested-loops window against window (Oct 2026 outage, every range above 1h 503'd); the LIMIT-driven `recent_blocks` stays outside it. Migration 000020 sets fixed autovacuum analyze/insert-vacuum thresholds on `block_builders`, `block_metrics` and `blobs` so histograms track the tip; `TestBuilderWindowQueriesSurviveStaleStatistics` reproduces the stale-histogram shape
- `/api/v1/records` — historical leaderboards (streaks, base fee peaks, busiest hours)
- `/api/v1/charts/blob-market`, `/api/v1/charts/attribution-usage`, `/api/v1/charts/cost-comparison`, `/api/v1/charts/blob-tips`, `/api/v1/charts/builder-share`, `/api/v1/charts/rolling-stats` — bucketed chart series. `blob-tips` reads `blobs.priority_fee_per_gas` directly and `builder-share` reads `block_builders` (no rollup carries either), so both reject `range=all`
- `/api/v1/stats` — historical stats
- `/api/v1/status` — indexer status
- `/api/v1/archive/audit`: indexed blobs compared with the blob archive (total, checked, missing). Written by `internal/indexer/archive_audit.go`, which runs only when `indexer.archive_audit_url` is set, looks every blob up oldest first, and keeps its progress as JSON under `archive_audit` in `indexer_metadata`. It relies on the exact text of bloar's 404 and 503 messages; an answer it does not recognize stops the audit rather than counting as a missing blob. Blobs that had no hash when it passed them count as unverifiable until the versioned hash backfill has filled them; the audit then looks that range up in place of its regular steps, so both share one pause and the archive's per-client read budget, and `next_block` and the checked count never restart. 404s for a network with no audit
- `/api/v1/dev/*` — development/debug endpoints (metrics, dashboard, logs, queries), gated by `server.dev_mode` and optional `server.dev_api_key`
- `/swagger/*` — Swagger UI
- `/mcp` (outside `/api/v1`; path from `mcp.path`) — streamable-HTTP MCP endpoint for LLM clients, mounted only when `mcp.enabled`. Fails closed: Bearer/X-API-Key must match a configured `mcp.keys` entry; each key may carry a tool allowlist. Tools dispatch to the REST handlers through `API.loopbackHandler()` (no edge middleware; the loopback clears the inherited chi route context), so they return the exact REST payloads. Tool catalogue (including `get_builders`, `get_builder`, `get_builder_share_chart`, `get_blob_inclusion`) lives in `internal/mcpserver/tools.go`; `cmd/api` validates allowlists against it at startup

### Configuration

Loaded via Viper: first reads `config.yaml` (or `CONFIG_PATH`), then environment variable overrides.

Key env vars: `DB_URL`, `PORT`, `DEV_MODE`, `LOG_LEVEL`, `RPC_URL`/`ETH_RPC_URL`, `START_BLOCK`, `NETWORK_<NAME>_*`.

MCP: `mcp.enabled`, `mcp.path`, `mcp.rate_limit_*` (per key **per replica**), `mcp.keys[]{name,key,tools}`. Secrets come from `MCP_API_KEYS`; when `mcp.keys` declares keys the env var may only fill in their secrets (undeclared names or tool lists there are load errors), and only when `mcp.keys` is empty does `name:secret[:tool1|tool2]` define principals outright. MCP validation runs only in API mode (`ValidateForAPI`): the indexer shares the ConfigMap but never gets the secret. Helm: `appConfig.mcp.keys[]` is rendered from an explicit field allowlist (`name`, `tools`; any other field fails the render) + `mcpSecret.existingSecret`.

The API uses `config.LoadForAPI()` (RPC URLs optional). The indexer uses `config.Load()` (RPC URLs required).

## Local Checks (run before pushing)

Run `make ci` to execute all checks locally. GHA CI is a backstop — catch issues here first.

`make ci` runs these in order:
1. **Swagger** (`make swagger`): generates local OpenAPI artifacts used by the API build
2. **Format** (`make fmt`): `gofmt -s` + `goimports` (auto-fixes in place)
3. **Vet** (`make vet`): `go vet ./...`
4. **Lint** (`make lint`): `golangci-lint run ./...` (config in `.golangci.yml`)
5. **Staticcheck** (`make staticcheck`): `staticcheck ./...`
6. **Test + Coverage** (`make test-coverage`): tests with 90% coverage threshold enforced
7. **Build** (`make build`): compiles both binaries
8. **Module verify**: `go mod verify`

Individual checks you can run:
- `make test` — quick test run (no coverage threshold)
- `make test-coverage` — tests with the same 90% coverage threshold enforced by CI
- `make test-race` — tests with `-race` flag
- `make lint-fix` — lint with auto-fix

After any code change, at minimum run: `make fmt && make lint && make test-coverage`

PR titles must follow [Conventional Commits](https://www.conventionalcommits.org/): `feat:`, `fix:`, `deps:`, `docs:`, `style:`, `refactor:`, `perf:`, `test:`, `build:`, `ci:`, `chore:`, `revert:`. Do not add assistant or tooling prefixes such as `[codex]`.

## Code Conventions

- Go module: `github.com/a-thomas-22/blob-indexer-api`
- Go 1.26.1
- HTTP framework: Chi v5 with middleware stack (RequestID, RealIP, rate limit, logging, recovery, timeout, CORS)
- Database queries: sqlx with `lib/pq` driver
- Logging: use `logger.Info/Error/Fatal/Debug` (Zap wrapper in `internal/logger/`)
- Config: Viper with mapstructure tags for struct binding
- Errors: handlers use `respondJSON`/`respondError` helpers

## Releases

Managed by **release-please** (`.github/workflows/release-please.yml`). The app and Helm chart are versioned independently.

- PR titles must follow [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `deps:`, `chore:`, etc.) without assistant/tooling prefixes such as `[codex]` — enforced by CI
- On merge to `main`, release-please maintains a running release PR with changelog
- Merging the release PR creates a GitHub Release + tag, which triggers Docker/Helm publish workflows
- After an app release, the `sync-chart-app-version` workflow job pushes a `fix(helm): update chart app version to X.Y.Z` commit to `main`, which makes release-please open a chart release PR pinning the new app version — merge it to publish the updated chart
- Config: `release-please-config.json`, `.release-please-manifest.json`
- Docker images: `registry.ahkc.win/public/blob-indexer-api-api`, `registry.ahkc.win/public/blob-indexer-api-indexer`
- Helm charts: `oci://registry.ahkc.win/public/charts/blob-indexer`

## Deployment

- **Docker**: Two images — `Dockerfile.api` (exposes port 8080) and `Dockerfile.indexer` (no exposed port)
- **Kubernetes**: Helm chart in `charts/blob-indexer/` with separate API and indexer deployments; PostgreSQL is provided externally
- **Tilt**: local K8s dev with hot reload (`Tiltfile` + `tilt-config.yaml`)
