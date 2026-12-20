# apps/flow — Hanzo Flow on /v1/flows (aliased at /v1/flow)

Hanzo Flow is the **one unified work execution plane** across Hanzo Cloud — covering both
reusable `hanzo.flow/v1` DAG templates and durable async device/fleet runs over the single
shared `hanzoai/tasks` engine.

## The Three Orthogonal Nouns

| Noun | Address | Responsibility |
|---|---|---|
| **Devices** | `/v1/devices` | Link, list, inspect, and revoke machines (immutable `dev_…` IDs; never mutable hostnames). |
| **Flows & Runs** | `/v1/flow` (`/v1/flows`) | Saved DAG definitions + **all executions** at `/v1/flow/runs` (sync DAG runs and async device runs). |
| **Compute** | `/v1/compute` | Machines, GPUs, clusters, and exclusive timeboxed leases (`/v1/compute/reservations`). |

## The served slice (13 typed ops, 0 untyped)

Both `/v1/flows/*` (canonical) and `/v1/flow/*` (singular alias via `manifest/number.go`) route here.

| op | what it does |
|---|---|
| `GET /v1/flow/status` | engine + schema, whether the org's store and shared scheduler opened |
| `GET /v1/flow` | one page of the org's saved flows, newest first |
| `POST /v1/flow` | mint `wf_…`, store name/description/graph/enabled/schedule; arm if enabled |
| `GET /v1/flow/{flow}` | the flow record, graph included |
| `PATCH /v1/flow/{flow}` | name, description, graph, locked, enabled, schedule; moves `updated_at` & syncs schedule |
| `DELETE /v1/flow/{flow}` | disarm durable schedule and delete the flow, its runs and its idempotency claims |
| `POST /v1/flow/{flow}/enable` | enable flow and arm durable `hanzoai/tasks` schedule if a schedule trigger is present |
| `POST /v1/flow/{flow}/disable` | disable flow and disarm any durable `hanzoai/tasks` schedule |
| `POST /v1/flow/{flow}/run` | execute the addressed saved flow synchronously; protected runs go through `gate.go` |
| `POST /v1/flow/runs` | **unified execution door:** pass `flow` (`wf_…`) for a sync DAG run, or `{type, target?, input, priority?, reservation_id?, when_idle_only?}` for a durable async device run |
| `GET /v1/flow/runs` | pass `?flow=wf_…` for a saved flow's run history, or omit `flow` to list org-wide async runs (`?status=`, `?target=`, `?type=`, `?limit=`) |
| `GET /v1/flow/runs/{id}` | inspect one durable run (closed status `queued\|running\|stalled\|completed\|failed\|canceled`, target, worker, failure cause, and result; redacts sealed `eval.*` results) |
| `POST /v1/flow/runs/{id}/cancel` | cancel a queued or running execution by id |

## Async Runs & Single Durable Engine

Async runs submitted to `POST /v1/flow/runs` never create a second queue or store. They
delegate over the internal ZAP plane to:
- `devices` (`DevicesHosts`) — verifies `target` is an active registry-issued `dev_…` owned by the org (raw hostnames are refused `400`).
- `compute` (`ComputeReservationCheck`) — enforces active exclusive machine reservations (`409 Conflict` + `Retry-After` unless authorized by `reservation_id`).
- `workflow` (`WorkflowEnqueue`, `WorkflowActivities`, `WorkflowActivity`, `WorkflowCancel`) — persists and dispatches through the one embedded `hanzoai/tasks` engine.

Sealed `eval.*` types cannot be submitted directly (`422`) and their results are redacted on `GET /v1/flow/runs/{id}`.

## Tenancy, Protected Runs, and Tests

- Org identity comes strictly from the validated principal (`principal.Acting`), never caller input.
- Saved workflows require `data.schema == "hanzo.flow/v1"` (`checkGraph`) and honor whole-graph server-side approvals (`gate.go`) + durable idempotency.
- Run tests: `CGO_ENABLED=0 go test -tags "sqlite_fts5 sqlite_math_functions" ./apps/flow/`.
