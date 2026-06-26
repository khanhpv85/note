# Game Slot Versioning Strategy

This document describes how **game-slot-service** and **api-gateway** handle versioning today, and the recommended approach for introducing **v2** and **v3** API versions alongside **different slot styles** (layouts/mechanics).

---

## Table of Contents

1. [Current State](#current-state)
2. [Two Orthogonal Dimensions](#two-orthogonal-dimensions)
3. [Recommended URL Shape](#recommended-url-shape)
4. [Recommended Architecture](#recommended-architecture)
5. [What to Avoid](#what-to-avoid)
6. [Rollout Plan](#rollout-plan)
7. [When to Split Deployments](#when-to-split-deployments)
8. [Summary](#summary)
9. [Key File References](#key-file-references)

---

## Current State

The platform already separates two ideas, but only one is explicit in URLs today.

| Dimension | How it works today | Example |
|-----------|-------------------|---------|
| **Game style / layout** | Same binary + same proto; different `RTP_PROFILE_CONFIG` JSON + separate Helm release | `5x5` paylines, `343` diamond, `ways` (no paylines) |
| **Routing to a style** | Gateway path suffix, not API version | `/grpc/v1/game-slot-5x5-soccer-legend/spin` |
| **API version** | Fixed at `v1` everywhere | `/grpc/v1/game-slot/spin` |
| **Wire contract** | Single unversioned proto | `package game_slot_service` |

### game-slot-service

**Root:** `gcs/game-slot-service`  
**Stack:** Rust workspace (Clean/Hexagonal Architecture)

```
REST / WebSocket / gRPC  →  use cases  →  IGameEngine  →  SlotGameEngine + RTP_PROFILE_CONFIG
```

| Layer | Versioning? | Notes |
|-------|-------------|-------|
| REST paths | **No** | Flat `/api/game/*`, no `/v1` prefix |
| gRPC package | **No** | `game_slot_service`, not `game_slot.v1` |
| OpenAPI doc | App semver | `1.0.0` |
| Proto submodule | Semantic tags | Shared via `proto-shared` git submodule |
| Game product versions | Yes (external) | `GameVersionService` in game-management |
| Deploy tags | Yes | Git tags `X.Y.Z` (prod), `develop/vX.Y.Z` (staging) |

**Deployment pattern:** One codebase → one Docker image → **many deployments** differentiated by:

1. `RTP_PROFILE_CONFIG` (game math/layout)
2. Per-game DB/Redis/Kafka secrets
3. Helm release name (`be-game-slot-{variant}`)

Example layout configs:

| Config file | `layout_type` | Style |
|-------------|---------------|-------|
| `config_5x5_soccer_legend_layout_rtp97.json` | `5x5` | Paylines |
| `config_343_goat_soccer_layout_rtp97.json` | `343` | Diamond 3-4-3 |
| `config_5x4ways_beachside_treats_layout_rtp97.json` | `5x4` | Ways, no paylines |
| `config_3x4x5x5x4x3ways_lucky_horse_layout_rtp96.json` | `345543` | Variable ways |

### api-gateway

**Root:** `gws/api-gateway`

The gateway accepts HTTP/REST from clients and forwards to backends via REST-to-gRPC translation.

**URL pattern:**

```
/{protocol}/{version}/{service}/{method}
```

Example: `/grpc/v1/game-slot/start` → protocol=`grpc`, version=`v1`, service=`game-slot`, method=`start`.

**Request flow:**

```
Client → Axum /grpc/*rest → RouteRequestService → InMemoryRouteResolver
       → UnifiedServiceClient → GrpcServiceClient → Backend gRPC service
```

| Step | File | What happens |
|------|------|--------------|
| HTTP entry | `modules/infrastructure/gateway/src/rest/routes/http.rs` | Catch-all `/grpc/*rest` |
| Route lookup | `modules/infrastructure/shared/src/adapters/route_repository.rs` | Exact path → wildcard prefix match |
| Target URL | `modules/application/src/use_cases/routing.rs` | Builds `grpc://{host}:{port}{target_path}` |
| Translation | `modules/infrastructure/shared/src/adapters/grpc/client.rs` | Dispatches to typed client by service |
| Game-slot client | `modules/infrastructure/shared/src/adapters/grpc/game_slot_client.rs` | Maps REST JSON ↔ proto |

**Configured game-slot route prefixes** (from `config/routes/grpc.json`):

| Path prefix | Backend env vars |
|-------------|------------------|
| `/grpc/v1/game-slot` | `HOST_GAME_SLOT`, `GRPC_PORT_GAME_SLOT` |
| `/grpc/v1/game-slot-5x5` | `HOST_GAME_SLOT_5x5`, `GRPC_PORT_GAME_SLOT_5x5` |
| `/grpc/v1/game-slot-4x5-ways` | `HOST_GAME_SLOT_4x5_WAYS`, … |
| `/grpc/v1/game-slot-5x4-ways` | `HOST_GAME_SLOT_5x4_WAYS`, … |
| `/grpc/v1/game-slot-3x4x5x5x4x3ways` | `HOST_GAME_SLOT_3x4x5x5x4x3_WAYS`, … |
| `/grpc/v1/game-slot-5x5-soccer-legend` | `HOST_GAME_SLOT_5x5_SOCCER_LEGEND`, … |
| `/grpc/v1/game-slot-5x4-soccer-legend` | `HOST_GAME_SLOT_5x4_SOCCER_LEGEND`, … |
| `/grpc/v1/game-slot-343-goat-soccer` | `HOST_GAME_SLOT_343_GOAT_SOCCER`, … |

All `game-slot-*` variants share **`GameSlotGrpcClient`** and the same proto (`game_slot_service.proto`). Only the backend host/port differs.

**Versioning in gateway today:**

| Mechanism | Status | Details |
|-----------|--------|---------|
| URL path version | **v1 only** | All routes use `/grpc/v1/...` or `/api/v1/...`. No `/v2` or `/v3`. |
| `x-api-version` header | Partial | Read and echoed in response metadata. **Not used for route selection.** |
| `version_header` route field | Unused | Always `null` in route configs. |
| Mobile prefix | Client channel | `/mobile/grpc/v1/...` — same routes, different response filtering. |

**Game-slot entry points:**

1. **Direct gRPC REST paths:** `POST /grpc/v1/game-slot/{method}` (and variant prefixes)
2. **Unified game action API:** `POST /grpc/v1/games` with `"game_type": "slot"` and optional `game_info.endpoint`
3. **Legacy REST proxy:** `/api/v1/game-slot` → HTTP backend (separate from gRPC translation)

**Contrast with other services:**

- **Plinko** uses `package plinko.v1` in proto — platform convention for versioned game services; slot does not follow this yet.
- **Game-history V2** adds unified game action support for `/grpc/v1/games` routing — external history routing, not in-service API version for game-slot.

---

## Two Orthogonal Dimensions

Do **not** use `/grpc/v2/` and `/grpc/v3/` only for layout differences. The platform already has a better pattern for that via route suffixes.

| Dimension | Purpose | Mechanism |
|-----------|---------|-----------|
| **API version** (`v1`, `v2`, `v3`) | Wire contract, JSON shape, backward compatibility | URL `/grpc/v{n}/` + proto package |
| **Game style / variant** | Math, layout, mechanics | `RTP_PROFILE_CONFIG` + deployment + route suffix |

```mermaid
flowchart TB
  subgraph client [Client]
    FE[Frontend / Provider]
  end

  subgraph gateway [API Gateway]
    V1["/grpc/v1/game-slot-{variant}/spin"]
    V2["/grpc/v2/game-slot-{variant}/spin"]
    V3["/grpc/v3/game-slot-{variant}/spin"]
  end

  subgraph backend [game-slot-service deployments]
    D1["be-game-slot-5x5-soccer-legend\nRTP_PROFILE_CONFIG=5x5"]
    D2["be-game-slot-343-goat-soccer\nRTP_PROFILE_CONFIG=343"]
  end

  FE --> V1 & V2 & V3
  V1 --> D1
  V2 --> D1
  V3 --> D2
```

---

## Recommended URL Shape

Combine API version and game variant in the path:

```
/grpc/{apiVersion}/game-slot[-{variant}]/{method}
```

| URL | Meaning |
|-----|---------|
| `/grpc/v1/game-slot-5x5-soccer-legend/spin` | v1 contract, 5x5 payline style (today) |
| `/grpc/v2/game-slot-5x5-soccer-legend/spin` | v2 contract, same math/style |
| `/grpc/v3/game-slot-343-goat-soccer/spin` | v3 contract, 343 diamond style |

**Target endpoints:**

```
POST /grpc/v2/game-slot-5x5-soccer-legend/start
POST /grpc/v2/game-slot-5x5-soccer-legend/spin
POST /grpc/v3/game-slot-343-goat-soccer/spin
POST /grpc/v3/game-slot-5x4-ways-beachside/spin
```

---

## Recommended Architecture

### 1. Keep one game-slot-service repo and one Docker image

CI already deploys one image with many Helm releases via `RTP_PROFILE_CONFIG`.

For **new slot styles**:

- Add JSON configs under `main/config/`
- Add feature logic in `resolve_spin/feature_*` only when mechanics differ
- Deploy as `be-game-slot-{variant}` (existing pattern)

No separate microservice per style unless math engines diverge completely.

### 2. Version protos in proto-shared (follow plinko pattern)

Plinko uses `package plinko.v1`. Slot should mirror that:

```
proto/
  game_slot/v1/game_slot_service.proto   # move/rename current (backward compat)
  game_slot/v2/game_slot_service.proto   # new DTOs / RPCs
  game_slot/v3/game_slot_service.proto   # next generation
```

Each package gets its own `GameSlotService` with the same **core RPCs** where possible:

- `StartGame`, `ResolveSpin`, `EndGame`, `GetGameSession`, `GetGameHistory`, jackpot RPCs

v2/v3 can differ in:

- Response shape (e.g. simplified reels for mobile, richer `SymbolBlockDto`)
- Optional fields, renamed JSON-friendly structures
- New RPCs without breaking v1 clients

### 3. Single gRPC server, multiple registered services

Register v1 + v2 + v3 on the **same port** in `modules/infrastructure/grpc/src/server.rs`:

```rust
Server::builder()
    .add_service(v1_game_slot_service)
    .add_service(v2_game_slot_service)
    .add_service(v3_game_slot_service)
    .serve(addr)
    .await?;
```

Each version is a **thin adapter** over shared use cases:

```
modules/infrastructure/grpc/
  src/service/
    v1/game_slot_service.rs   # current mapping
    v2/game_slot_service.rs   # v2 DTO ↔ domain
    v3/game_slot_service.rs   # v3 DTO ↔ domain
  src/mapper/
    v1.rs
    v2.rs
    v3.rs
```

Shared domain/application stay unchanged — only presentation mappers differ.

### 4. api-gateway: route config + version-aware clients

**Phase 1 — routing only** — add entries in `config/routes/grpc.json`:

```json
{
  "path": "/grpc/v2/game-slot-5x5-soccer-legend",
  "protocol": "grpc",
  "backends": [{
    "host": "${HOST_GAME_SLOT_5x5_SOCCER_LEGEND}",
    "port": "${GRPC_PORT_GAME_SLOT_5x5_SOCCER_LEGEND:-9090}"
  }],
  "is_wildcard_path": true,
  "requires_auth": true
}
```

`ParsedRoute` already parses `v2`/`v3`; `GameSlot*` still maps to `GameSlotGrpcClient` when proto RPC names match.

**Phase 2 — divergent protos** — extend gateway:

- Add `GameSlotV2GrpcClient`, `GameSlotV3GrpcClient`
- Branch on `parsed.version` in `client.rs`:

```rust
match (parsed.version.as_str(), parsed.service.as_str()) {
    ("v2", s) if s.starts_with("GameSlot") => Service::GameSlotV2,
    ("v3", s) if s.starts_with("GameSlot") => Service::GameSlotV3,
    (_, s) if s.starts_with("GameSlot") => Service::GameSlot,
    ...
}
```

### 5. Style stays in config + deployment

Engine selection is already config-driven via `IGameEngine` + `game_configurations`. New styles = new JSON + optional `feature_*` modules — not a new API version unless the wire format must change.

---

## What to Avoid

| Anti-pattern | Why |
|--------------|-----|
| `/grpc/v2/game-slot` = one style, `/grpc/v3/game-slot` = another **without variant suffix** | Loses ability to run multiple games on the same API version |
| Separate repos/images per v2/v3 | Duplicates wallet, jackpot, Kafka, migrations |
| Gateway-only versioning (same proto, transform JSON) | Hides contract from proto-shared; hard to keep socket-gateway / history in sync |
| Replacing `game-slot-5x5-soccer-legend` routes with only `v2`/`v3` | Breaks existing FE (`fe-game-sl-5` uses `/grpc/v1/game-slot-5x5-soccer-legend`) |

**Keep v1 routes indefinitely** for backward compatibility.

---

## Rollout Plan

### Phase 1 — Gateway routes (no backend change)

- Add `/grpc/v2/game-slot-*` and `/grpc/v3/game-slot-*` entries pointing to the **same** backends as v1
- Validates routing, auth, Helm env vars
- Zero risk if clients are not switched yet

### Phase 2 — Proto v2 in proto-shared

- Define `game_slot.v2` with the response shape new frontends need
- Implement v2 gRPC adapter in game-slot-service (shared use cases)
- Add `GameSlotV2GrpcClient` in api-gateway
- Point `/grpc/v2/game-slot-{variant}` to backends running the new binary

### Phase 3 — New slot style under v2 or v3

- New `config_*_layout_rtp*.json`
- New Helm release `be-game-slot-{new-variant}`
- New gateway routes: `/grpc/v2/game-slot-{new-variant}/...`
- Register game in game-management with `history_endpoint` / routing key

### Phase 4 — Unified games API (optional)

Extend `/grpc/v1/games` (and later v2) so `game_info.endpoint` can be `/grpc/v2/game-slot-5x5-soccer-legend` — same pattern as today, new version prefix.

---

## When to Split Deployments

Split deployments (not repos) only if:

- v3 needs a **different DB schema** or migration path you cannot share
- v3 engine is a **rewrite** (e.g. cluster-pays vs line-based) with incompatible session state
- You need **independent rollout/RTP** per generation

Even then: shared `modules/domain` + `modules/application`, version-specific `engine/` or `grpc/v3/`.

---

## Summary

| Concern | Best approach |
|---------|----------------|
| **Different slot styles** | Keep current model: `RTP_PROFILE_CONFIG` + `be-game-slot-{variant}` + `/grpc/v{n}/game-slot-{variant}/...` |
| **API v2 / v3** | Version protos in `proto-shared` (`game_slot.v2`, `game_slot.v3`); thin gRPC layers; register all on one gRPC port |
| **api-gateway** | New `grpc.json` routes per `{version}/{variant}`; version-specific clients only when proto differs |
| **Shared logic** | One use-case layer; mappers per API version; one Kafka topic / history integration |

---

## Key File References

### game-slot-service

| Concern | Path |
|---------|------|
| Bootstrap / DI | `gcs/game-slot-service/main/src/main.rs` |
| REST routes | `gcs/game-slot-service/modules/infrastructure/rest/src/router.rs` |
| gRPC server | `gcs/game-slot-service/modules/infrastructure/grpc/src/server.rs` |
| gRPC impl | `gcs/game-slot-service/modules/infrastructure/grpc/src/service/game_slot_service.rs` |
| Spin orchestration | `gcs/game-slot-service/modules/application/src/usecase/resolve_spin_service.rs` |
| Slot math | `gcs/game-slot-service/modules/infrastructure/engine/src/slot_engine.rs` |
| Domain contract | `gcs/game-slot-service/modules/domain/src/engine.rs` |
| Service proto | `gcs/game-slot-service/proto/game_slot_service.proto` |
| Game configs | `gcs/game-slot-service/main/config/config_*.json` |
| CI root | `gcs/game-slot-service/.gitlab-ci.yml` |
| Staging/prod deploy | `gcs/game-slot-service/ci/stg-prod.gitlab-ci.yml` |
| Helm example | `gif/devops-hennessy/helmfile/staging/be-game-slot-5x5-soccer-legend/values.yaml.gotmpl` |

### api-gateway

| Concern | Path |
|---------|------|
| gRPC routes config | `gws/api-gateway/config/routes/grpc.json` |
| REST routes config | `gws/api-gateway/config/routes/rest.json` |
| Main config | `gws/api-gateway/config/gateway.json` |
| HTTP router | `gws/api-gateway/modules/infrastructure/gateway/src/rest/routes/http.rs` |
| Route parsing | `gws/api-gateway/modules/infrastructure/shared/src/adapters/mod.rs` |
| gRPC dispatch | `gws/api-gateway/modules/infrastructure/shared/src/adapters/grpc/client.rs` |
| Game-slot client | `gws/api-gateway/modules/infrastructure/shared/src/adapters/grpc/game_slot_client.rs` |
| Unified games API | `gws/api-gateway/modules/infrastructure/gateway/src/rest/routes/game_action.rs` |
| Config loading | `gws/api-gateway/modules/infrastructure/shared/src/config/settings.rs` |
| Mobile response filters | `gws/api-gateway/modules/infrastructure/shared/src/response/filter.rs` |
| Proto | `gws/api-gateway/proto/game_slot_service.proto` |

### Reference patterns

| Pattern | Path |
|---------|------|
| Plinko v1 proto package | `gcs/game-plinko-service/proto/game_plinko_service.proto` (`package plinko.v1`) |
| Game-history V2 comment | `proto/game_history_service.proto` |
| FE endpoint usage | `gfe/fe-game-sl-5/assets/scripts/infrastructure/adapters/game-api/game-api.service.ts` |
