# HEN Gaming Platform — System Architecture

|  |  |
|-------|-------|
| **Scope** | `gws` · `gcs` · `gss` · `gfe` |
| **Version** | 1.1 |
| **Last updated** | June 2026 |

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [High-Level Architecture](#2-high-level-architecture)
3. [Service Inventory](#3-service-inventory)
   - [3.1 @gws — Game Gateway](#31-gws--game-gateway)
   - [3.2 @gcs — Game Core Services](#32-gcs--game-core-services)
   - [3.3 @gss — Game Support](#33-gss--game-support)
   - [3.4 @gfe — Frontend & BO](#34-gfe--frontend--bo)
4. [Production Deployment](#4-production-deployment)
5. [Layered Architecture](#5-layered-architecture)
6. [Data & Messaging Architecture](#6-data--messaging-architecture)
   - [6.1 Data Cluster](#61-data-cluster)
   - [6.2 Event Plane](#62-event-plane)
   - [6.3 Kafka Topic Strategy](#63-kafka-topic-strategy)
7. [Security Architecture](#7-security-architecture)
8. [Kubernetes — Auto Scale](#8-kubernetes--auto-scale)
   - [8.1 Scaling Dimensions](#81-scaling-dimensions)
   - [8.2 Socket Gateway + Redis](#82-socket-gateway--redis)
9. [Scale Patterns](#9-scale-patterns)
   - [9.1 Kafka — Event-Driven Decoupling](#91-kafka--event-driven-decoupling)
   - [9.2 WebSocket Pub/Sub](#92-websocket-pubsub)
   - [9.3 Redis — Low-Latency Hot Path](#93-redis--low-latency-hot-path)
10. [End-to-End Game Session Flow](#10-end-to-end-game-session-flow)
    - [10.1 Play by Socket Gateway](#101-play-by-socket-gateway)
    - [10.2 Play by API Gateway](#102-play-by-api-gateway)
11. [Pros & Cons](#11-pros--cons)
    - [11.1 Strengths](#111-strengths)
    - [11.2 Weaknesses / Risks](#112-weaknesses--risks)
12. [Load Testing & Performance Validation (K6)](#12-load-testing--performance-validation-k6)
    - [12.1 Tooling & Location](#121-tooling--location)
    - [12.2 Test Architecture](#122-test-architecture)
    - [12.3 Scenario Catalog](#123-scenario-catalog)
    - [12.4 BO Portal Integration](#124-bo-portal-integration)
    - [12.5 Operational Notes](#125-operational-notes)
13. [Technology Summary](#13-technology-summary)
14. [Decision Log](#14-decision-log)
15. [Review Checklist](#15-review-checklist)
- [Appendix A — Glossary](#appendix-a--glossary)
- [Appendix B — Helm Release Index](#appendix-b--helm-release-index)

---

## 1. Executive Summary

The HEN gaming platform is a **Kubernetes-native microservice architecture** on EKS, deployed via **Helmfile**.

### 1.1 Platform planes

| Plane | Repo | Role |
|-------|------|------|
| **Game Gateway (GWS)** | `gws/` | Public entry — REST API + real-time WebSocket |
| **Game Core Services (GCS)** | `gcs/` | Gameplay, sessions, wallet, ledger, anti-fraud |
| **Game Support (GSS)** | `gss/` | Auth, providers, promotions, payments, compliance, analytics, history |
| **Frontend (GFE)** | `gfe/` | Player portals, admin UI, BO client portal (includes K6 load-test harness) |

### 1.2 Data cluster

Shared stores live **outside application pods**, reachable via NetworkPolicy egress.

| Store | Primary service(s) | Role in production |
|-------|-------------------|-------------------|
| **PostgreSQL (RDS)** | GCS + GSS (OLTP) | Transactional source of truth — users, sessions, promotions, wallet backup, game config (`sslmode=require`) |
| **Redis (Valkey)** | wallet, socket-gateway, games, promotion-service, analytics | Hot cache — balances, locks, WS pub/sub, idempotency, query cache |
| **Elasticsearch** | `game-history-service` | **Search layer** — keyword / filter queries on history (`game-history` index); projection, not canonical store |
| **ClickHouse** | `analytics-service`, `game-history-service` | **Report / OLAP** — win-loss aggregates, currency rates, commission metrics; BO and operational reporting **Event store** — durable ingestion of game events from Kafka; long-retention history, replay source |

**Ingestion path:** game services → **Kafka** → `game-history-service` / `analytics-service` → **ClickHouse**. Interactive search on history uses **Elasticsearch** as a read-optimized projection of the same event stream.

| Layer | Store | Query pattern |
|-------|-------|---------------|
| OLTP | RDS | Point reads/writes, ACID |
| Events & reports | ClickHouse | Append-heavy analytics, aggregations, retention |
| Search | Elasticsearch | Full-text / filtered lookup on `common` + `response.*` fields |
| Hot path | Redis | Sub-ms cache during gameplay |

### 1.3 Design goals

- **High concurrency** — stateless pods, Redis pub/sub, Kafka buffering
- **Financial integrity** — Redis wallet cache (fast path) + ledger audit; prod operators debited via client-wallet callback
- **Clear entry points** — players → Socket Gateway; game support & admin → API Gateway
- **Validated at scale** — K6 load tests through the real API gateway (`gfe/fe-bo-client-portal/tools/k6-gateway`)

---

## 2. High-Level Architecture

```mermaid
flowchart TB
    subgraph Users
        P[Players]
        A[Admins / BO]
    end

    subgraph GWS["@gws — Game Gateway"]
        SG[socket-gateway · be-socket-gateway]
        AG[api-gateway · be-api-gateway]
    end

    subgraph GCS["@gcs — Game Core Services"]
        direction TB
        subgraph GameLogic["Game Logic Tier"]
            GS[game-slot-service]
            GP[game-plinko-service]
            CR[crash-game-service]
            IG[instant-game-service]
        end
        GM[game-management-service]
        AF[anti-fraud-service]
        WS[wallet-service]
        LS[ledger-service]
    end

    subgraph GSS["@gss — Game Support"]
        direction TB
        AUTH[auth-service]
        PROV[provider-service]
        PROM[promotion-service]
        PAY[payment-service]
        COMP[compliance-service]
        ENG[engagement-service]
        MON[monetization-service]
        INV[invoice-service]
        GH[game-history-service]
        ANA[analytics-service]
        UPL[upload-service]
    end

    subgraph DataCluster["Data Cluster"]
        RDS[(PostgreSQL RDS)]
        R[(Redis / Valkey)]
        ES[(Elasticsearch)]
        CH[(ClickHouse)]
    end

    subgraph EventPlane["Event Plane"]
        K[Kafka]
    end

    P -->|WSS + JWT| SG
    P -->|REST| AG
    A -->|REST| AG

    SG --> GM & GS & GP & CR & IG
    AG --> AUTH & GH & ANA & UPL

    GCS & GSS --> RDS
    GCS & GSS --> R
    GH --> ES
    GH --> CH
    ANA --> CH
    GM & GS & GP & CR --> K
    K --> GH & ANA
    GM & GS & GP & CR & IG --> WS
```

Request Paths

| # | Path | Entry | Flow |
|---|------|-------|------|
| 1 | Real-time play | Socket Gateway | WS → JWT → `service:domain:action` → gRPC → GC/GS → GM verify → wallet (checkBalance · placeBets · settleBets) → Kafka → `BroadcastEvent` |
| 2 | API | API Gateway | HTTP → JWT → `/grpc/v1/games` → GC/GS → GM verify → wallet (checkBalance · placeBets · settleBets) → Kafka → sync JSON |
| 3 | Admin / BO | API Gateway | Same as #2; RBAC via `auth-service` |
| 4 | Async pipelines | Kafka | Game events → game-history, analytics |

---

## 3. Services

### 3.1 @gws — Game Gateway

| Service | Repo path | Helm release | Stack | Status |
|---------|-----------|--------------|-------|--------|
| api-gateway | `api-gateway` | `be-api-gateway` | Rust / Axum | **Prod** |
| socket-gateway | `socket-gateway` | `be-socket-gateway` | Rust / Axum | **Prod** |
| proto_shared | `proto_shared` | — | Protobuf | Shared contracts |

**Prod ingress:** `api.{base_be_domain}`; WebSocket via `be-socket-gateway` (namespace `hennessy-prod`).

### 3.2 @gcs — Game Core Services

| Service | Repo path | Helm release | Stack | Status |
|---------|-----------|--------------|-------|--------|
| game-management-service | `game-core/game-management-service` | `be-game-management` | Rust | **Prod** |
| game-slot-service | `game-core/game-slot-service` | `be-game-slot-*` | Rust | **Prod** (per title) |
| game-plinko-service | `game-core/game-plinko-service` | `be-game-plinko-pl-1` | Rust | **Prod** |
| crash-game-service | `game-core/crash-game-service` | `be-crash-game-cr-1` | Rust | **Prod** |
| instant-game-service | `game-core/instant-game-service` | `be-instant-game-in-1` | Rust | **Prod** |
| wallet-service | `game-core/wallet-service` | `be-wallet` | Rust | **Prod** |
| ledger-service | `game-core/ledger-service` | — | Rust | Planned |
| anti-fraud-service | `game-core/anti-fraud-service` | — | Rust | Planned |
| core-utils | `game-core/core-utils` | — | Rust lib | Shared library |

> **Wallet (`be-wallet`):** **Redis cache** — `LockFunds` / `WalletPlaceBets` for internal & load-test play (no provider HTTP). **Client wallet** — `ExternalWalletExecute` HTTP callback to operator balance (`url_callback`, HMAC-signed) in production.

### 3.3 @gss — Game Support

| Service | Repo path | Helm release | Stack | Status |
|---------|-----------|--------------|-------|--------|
| auth-service | `game-support/auth-service` | `be-auth` | Kotlin / Spring / gRPC | **Prod** |
| promotion-service | `game-support/promotion-service` | — | Kotlin / Spring / R2DBC | **New** |
| compliance-service | `game-support/compliance-service` | — | — | Planned |
| engagement-service | `game-support/engagement-service` | — | — | Planned |
| monetization-service | `game-support/monetization-service` | — | — | Planned |
| invoice-service | `game-support/invoice-service` | — | — | Planned |
| game-history-service | `game-support/game-history-service` | `be-game-history` | Kotlin / Spring | **Prod** |
| analytics-service | `game-support/analytics-service` | `be-analytics` | Rust | **Prod** |
| upload-service | `game-support/upload-service` | `be-upload` + `s3-be-upload` | Rust | **Prod** |
| shared-library | `game-support/shared-library` | — | Kotlin | Shared library |

### 3.4 @gfe — Frontend & BO

| App | Repo path | Helm release | Stack | Status |
|-----|-----------|--------------|-------|--------|
| fe-bo-client-portal | `gfe/fe-bo-client-portal` | `fe-bo-client-portal` | Blazor / .NET | **Prod** |
| fe-admin-game-platform | `gfe/fe-admin-game-platform` | `fe-admin-game-platform` | — | **Prod** |
| fe-game-portal | `gfe/fe-game-portal` | `fe-game-portal` | — | **Prod** |
| fe-game-* | `gfe/fe-game-*` | `fe-game-*` | — | **Prod** (per title) |

**Load testing:** `fe-bo-client-portal` embeds **Grafana k6** in its Docker image and ships the `tools/k6-gateway` harness for gateway-level load tests and revenue simulation. See [§12](#12-load-testing--performance-validation-k6).

---

## 4. Production Deployment

```mermaid
flowchart TB
    HF[helmfile.yaml.gotmpl] --> EKS[EKS: devops-when001-prod-eks]
    HF --> NS[namespace: hennessy-prod]

    subgraph Releases["Helm releases"]
        BE_GW[be-api-gateway · be-socket-gateway]
        BE_CORE[be-game-management · be-wallet · be-game-slot-* · be-game-plinko-pl-1 · be-crash-game-cr-1 · be-instant-game-in-1]
        BE_GSS[be-auth · be-game-history · be-analytics · be-upload]
        FE[fe-game-* · fe-admin-game-platform · fe-bo-client-portal · fe-game-portal]
        S3[s3-be-upload]
    end

    EKS --> Releases
    Releases --> RDS[(RDS PostgreSQL)]
    Releases --> R[(Valkey / Redis)]
    Releases --> ES[(Elasticsearch)]
    Releases --> K[Kafka]
```

## 5. Layered Architecture

All services follow **Clean / Hexagonal Architecture**:

```
┌─────────────────────────────────────────┐
│  Presentation (REST, gRPC, WebSocket)   │
├─────────────────────────────────────────┤
│  Application (Use Cases, Ports)         │
├─────────────────────────────────────────┤
│  Domain (Entities, Business Rules)      │
└─────────────────────────────────────────┘
         ↑ persistence · kafka · redis adapters
```

| Convention | Detail |
|------------|--------|
| Inter-service RPC | gRPC + Protobuf |
| External HTTP | REST via API Gateway |
| Contracts | `proto/` git submodules per repo |
| GWS / GCS | Rust — latency-critical paths |
| GSS | Kotlin / Spring — integrations, support CRUD |

---

## 6. Data & Messaging Architecture

```mermaid
flowchart LR
    subgraph Sync["Synchronous"]
        C[Client] --> SG[Socket Gateway]
        SG --> G[Game Service]
        G --> W[Wallet + Redis]
    end

    subgraph DataCluster["Data cluster"]
        RDS[(RDS PostgreSQL)]
        R[(Redis)]
        ES[(Elasticsearch)]
        CH[(ClickHouse)]
    end

    subgraph Async["Asynchronous"]
        G -->|publish| K[Kafka]
        K --> GH[game-history]
        K --> ANA[analytics]
    end

    subgraph Realtime["Real-time fan-out"]
        G -->|BroadcastEvent| SG
        SG --> R
        R --> SG2[Socket GW replicas]
    end

    G & GH --> RDS
    GH --> ES
    GH --> CH
    ANA --> CH
```

### 6.1 Data Cluster

| Store | Primary service(s) | Purpose |
|-------|-------------------|---------|
| **PostgreSQL (RDS)** | GCS + GSS | OLTP: users, sessions, promotions, wallet backup, game state |
| **Redis (Valkey)** | wallet, socket-gateway, games, promotion-service, analytics | Wallet hot cache (internal/test); locks, WS pub/sub, idempotency |
| **Elasticsearch** | `game-history-service` | Search projection — keyword / filter on history events |
| **ClickHouse** | `game-history-service`, `analytics-service` | Event store — Kafka-ingested game events, canonical long-term history, Report OLAP — win/loss, commissions, currency-enriched aggregates |

### 6.2 Event Plane

| Store | Consumers | Purpose |
|-------|-----------|---------|
| **Kafka** | games → game-history, analytics, game-management | Durable event stream; decouples gameplay from persistence |

### 6.3 Kafka Topic Strategy

| Topic pattern | Producers | Consumers |
|---------------|-----------|-----------|
| `game.{game-type}.events` | slot, plinko, crash, instant | game-history, analytics |
| `wallet.transactions` | wallet-service | ledger-service |
| `game-management.jackpot.*` | game-management | game-management |
| `game.history.dlq` | — | DLQ for history consumer |

---

## 7. Security Architecture

```mermaid
sequenceDiagram
    participant Client
    participant Gateway as API / Socket Gateway
    participant Auth as game-support/auth-service
    participant Core as GCS

    Client->>Auth: Login / External SSO (gRPC)
    Auth-->>Client: JWT
    Client->>Gateway: Bearer JWT
    Gateway->>Gateway: Validate JWT
    Gateway->>Core: Forward with user context
    Core->>Core: anti-fraud · session checks
```

Security Layers

| Layer | Mechanism | Implementation |
|-------|-----------|----------------|
| Edge | TLS, nginx ingress, country-block sidecar | `be-api-gateway`, `be-socket-gateway` |
| Gateway | JWT, rate limit, circuit breaker | `*` |
| Identity | JWT, RBAC, API keys, external login | `game-support/auth-service` (`be-auth`) |
| Network | Kubernetes NetworkPolicy | Egress to data subnet only |
| Data | RDS TLS, SOPS secrets | `default_secrets.yaml` |
| Application | Anti-fraud, idempotency, promotion budgets | GCS + GSS |

---

## 8. Kubernetes — Auto Scale

Prod runs on **EKS** with the **omnibus** Helm chart (`replicaCount` per release).

### 8.1 Scaling Dimensions

| Component | Trigger | Strategy |
|-----------|---------|----------|
| `be-api-gateway` | CPU, RPS | `replicaCount` / HPA |
| `be-socket-gateway` | Connections, CPU | Replicas + Redis pub/sub (**required**) |
| Game BE releases | CPU, sessions | Per-title independent scale |
| `be-game-history` | Kafka consumer lag | Consumer replicas / KEDA |
| RDS | Connection saturation | RDS Proxy, read replicas |
| Valkey | Memory, ops/sec | Cluster scale-out (`when001-valkey-*`) |

### 8.2 Socket Gateway + Redis

Cross-pod WebSocket broadcast depends on Redis:

1. Pod holds local connections + Redis registry
2. `BroadcastEvent` gRPC → local delivery + Redis channel `socket-gateway:broadcast`
3. All pods subscribe → fan-out to local connections

Without Redis, scaling `be-socket-gateway` replicas **breaks** multi-device delivery.

---

## 9. Scale Patterns

### 9.1 Kafka — Event-Driven Decoupling

| Problem | Solution |
|---------|----------|
| History write slows gameplay | Async consume from Kafka |
| Analytics on spin path | Fire-and-forget publish |
| Traffic spikes | Topic buffers; consumers catch up |
| New downstream | Add consumer group; no producer change |

### 9.2 WebSocket Pub/Sub

| Capability | Implementation |
|------------|----------------|
| Multi-device | Multiple `connection_id` per `user_id` |
| Multi-pod | Redis pub/sub on `be-socket-gateway` |
| Backend push | `SocketGatewayService.BroadcastEvent` gRPC |
| Target capacity | ~10K conn/pod, ~50K msg/s (socket-gateway) |

### 9.3 Redis — Low-Latency Hot Path

| Use case | Service |
|----------|---------|
| Session cache | game-management, game services |
| WS registry | `socket-gateway` |
| Query cache | `game-support, game-core` |

---

## 10. End-to-End Game Session Flow

Players reach gameplay through one of two gateway entry points. Both paths share the same **auth chain** and **downstream orchestration** — gateway → game service (GC/GS) → game-management verify → wallet (`checkBalance` / `placeBets` → gameplay → `settleBets`) → Kafka; they differ in **wire protocol** and **how results are delivered**.

| Aspect | Socket Gateway (`be-socket-gateway`) | API Gateway (`be-api-gateway`) |
|--------|--------------------------------------|--------------------------------|
| Protocol | WebSocket (WSS) | HTTP REST |
| Ingress | `wss://…/ws?token=<jwt>` | `https://api.{base_be_domain}` |
| Message shape | Event: `service:domain:action` | `POST /grpc/v1/games` with `game_type` + `action`, or `/api/v1/game-management/…` |
| Result delivery | **Push** — `BroadcastEvent` gRPC → Redis pub/sub → all user connections | **Pull** — synchronous JSON response in HTTP body |
| Typical clients | Crash / Rocket Shoot, live round updates, multi-device sync | Slot, Plinko, Instant (Chickick), K6 load tests, BO integrations |

---

### 10.1 Play by Socket Gateway

Real-time gameplay path. The gateway holds persistent WebSocket connections, routes client events to backend gRPC via `HandleSocketEvent`, and receives server-initiated pushes via `BroadcastEvent` (Redis pub/sub when scaled horizontally — see [§8.2](#82-socket-gateway--redis)).

```mermaid
sequenceDiagram
    participant U as Player
    participant SG as be-socket-gateway
    participant R as Redis
    participant GM as be-game-management
    participant GC as game-crash
    participant W as be-wallet
    participant K as Kafka
    participant GH as be-game-history

    U->>SG: WSS connect (?token=JWT)
    Note over SG: Validate JWT · register connection

    U->>SG: crash_game:round:place_bet
    SG->>GC: HandleSocketEvent (gRPC)
    GC->>GM: verify session · game config · agent binding · bet profile
    GM-->>GC: OK (or reject)
    GC->>W: checkBalance
    GC->>W: placeBets
    Note over GC: execute bet (round / bet engine)
    GC->>W: settleBets
    GC->>K: publish game.*.events
    GC->>SG: BroadcastEvent (gRPC)
    SG->>R: pub/sub broadcast channel
    R->>SG: fan-out to peer pods
    SG-->>U: game:update (push)

    K->>GH: async persist → ClickHouse + ES
```

> **Crash / Rocket Shoot** — connect once, then exchange `crash_game:round:*` events (`place_bet`, `cash_out`, `round:result`) with server-pushed round lifecycle updates — no polling. Session / lobby events may still route to `game_management_service` for room membership and shared state.

---

### 10.2 Play by API Gateway

Request/response path for turn-based games and integrations. The gateway validates JWT + `x-api-key`, maps `x-session-token` into wallet context, and forwards to the target **game service** (not game-management) over gRPC. Game services call back to **game-management** to verify config and binding, then orchestrate the wallet lifecycle before and after gameplay. The **full spin/round result** is returned in the HTTP response; there is no `BroadcastEvent` push.

```mermaid
sequenceDiagram
    participant U as Player
    participant AG as be-api-gateway
    participant GM as be-game-management
    participant GS as game-slot / plinko / instant
    participant W as be-wallet
    participant K as Kafka
    participant GH as be-game-history

    Note over U,AG: Auth chain → JWT + x-session-token + x-api-key

    U->>AG: POST /grpc/v1/games (start_game)
    AG->>AG: Validate JWT · map wallet headers
    AG->>GS: gRPC StartGame
    GS->>GM: verify provider-game binding · RTP pool
    GS->>W: checkBalance
    GS-->>AG: session + balance snapshot
    AG-->>U: 200 JSON (session.id)

    U->>AG: POST /grpc/v1/games (resolve_spin)
    AG->>GS: gRPC ResolveSpin
    GS->>GM: verify session · bet profile · game config
    GM-->>GS: OK (or reject)
    GS->>W: checkBalance
    GS->>W: placeBets
    Note over GS: spin engine (RNG · features · payout)
    GS->>W: settleBets
    GS->>K: publish game.slot.events
    GS-->>AG: spin result + balance
    AG-->>U: 200 JSON (spin + balance)

    K->>GH: async persist → ClickHouse + ES
```

> **K6 load tests** (`fe-bo-client-portal/tools/k6-gateway`) exercise this API Gateway path for slot, plinko, and instant games; crash revenue tests may use a dedicated WSS URL for round events. See [§12](#12-load-testing--performance-validation-k6).

---

## 11. Pros & Cons

### 11.1 Strengths

| Area | Detail |
|------|--------|
| Three-plane split | GWS / GCS / GSS — clear ownership |
| Data cluster | RDS + Valkey + ES wired in helmfile values |
| Performance | Rust core + Redis-first wallet |
| Event-driven | Kafka decouples history/analytics from spins |
| Edge hardening | Country-block sidecar, netpol, SOPS |
| Load-test coverage | K6 harness exercises all prod game types through real gateway |

### 11.2 Weaknesses / Risks

| Area | Detail |
|------|--------|
| GraphQL | On api-gateway roadmap, not shipped |
| Load-test isolation | K6 uses real gateway + agents; must run under dedicated `LOAD_TEST_AGENT`, not production agents |
| Integration / contract tests | GitLab CI runs per-service unit tests (`cargo test --lib`); cross-service gRPC/Kafka contracts and staging smoke are manual or repo-local |
| Quality gates | No org-wide coverage or static-analysis (SonarQube, `cargo-tarpaulin`, JaCoCo thresholds) — bar varies by service |

---

## 12. Load Testing & Performance Validation (K6)

The platform is load-tested end-to-end through the **public API gateway** — real auth, real agents, real game flows. The harness lives in `frontend/game/fe-bo-client-portal/tools/k6-gateway` and is bundled into the `fe-bo-client-portal` container (`grafana/k6` binary + scripts).

### 12.1 Tooling & Location

| Item | Path / detail |
|------|---------------|
| Harness root | `frontend/game//fe-bo-client-portal/tools/k6-gateway/` |
| Entry script | `run.sh` — smoke, baseline, redline, per-game gateway, revenue simulation |
| Player setup | `setup_players.sh` — register `lt_*` accounts, top-up wallet, prefetch JWTs |
| Config | `.env.config` (secrets, gateway URL, agent pools) — not committed; copy from `.env.config.example` |
| Token cache | `tokens/tokens.csv` — pre-fetched JWTs to avoid login storms at high VU |
| Reports | `reports/{jobId}/{scenario}/` — `summary.json`, `gateway_summary.json`, `revenue_summary.json` |
| Docker | `fe-bo-client-portal` Dockerfile copies `tools/k6-gateway` and `/usr/bin/k6` into the image |

**Player naming:** accounts use the `lt_` prefix (e.g. `lt_x_2426b7_0@mail.com`) so load-test traffic is filterable in BO and analytics.

### 12.2 Test Architecture

```mermaid
flowchart LR
    subgraph BO["fe-bo-client-portal"]
        UI[Simulation UI]
        API["/api/simulation"]
        RUN[K6SimulationRunner]
    end

    subgraph K6["tools/k6-gateway"]
        RS[run.sh]
        SC[scenarios/]
        FL[flows/]
        TK[tokens/tokens.csv]
    end

    subgraph Gateway["@gws"]
        AG[be-api-gateway]
    end

    subgraph Backend["GCS + GSS"]
        AUTH[auth-service]
        GMS[game services]
        WAL[wallet-service]
    end

    UI --> API --> RUN --> RS
    RS --> SC --> FL
    FL -->|REST / WSS + JWT| AG
    AG --> AUTH & GMS & WAL
    RS --> TK
```

**Auth path (per VU):**

1. `setup_players.sh` — `POST /auth/register` → `POST /auth/login` → `POST /wallet/external-wallet-execute` (top-up)
2. `prefetch_tokens.js` — bulk pre-login (default ~4000 players) → `tokens.csv`
3. At runtime — VU reads token from `SharedArray`; optional `auth/external-login` → `verify-short-link` → game session

**Game flows** (`flows/`):

| Flow | Protocol | Games |
|------|----------|-------|
| `slot_gateway.js` | REST | Football Legends, Goat Soccer |
| `plinko_gateway.js` | REST | Plinko |
| `crash_gateway.js` | WebSocket | Rocket Shoot (crash) |
| `chickick_gateway.js` | REST | Chickick (instant) |
| `ws_churn.js` | WebSocket | Connect/disconnect churn (~5% of VUs in baseline) |

All traffic enters via **`be-api-gateway`** — the same path production clients use.

### 12.3 Scenario Catalog

| Command (`run.sh`) | Purpose | Default load |
|--------------------|---------|--------------|
| `smoke` / `gateway` | All games, quick sanity | ~120 CCU, ~4 min |
| `baseline` | 4h soak — steady-state, auth-cache drift, connection leaks | 120–400 VUs, `SOAK_DURATION=4h` |
| `redline` | Step-to-failure — find Maximum Sustainable Throughput (MST) | 60→600 VU ladder; abort on P95 > 3s or error > 1% |
| `pipeline` | smoke → baseline → redline | Sequential |
| `gateway-fbl` / `gateway-goat` / `gateway-plinko` / `gateway-crash` / `gateway-chickick` | Single-game gateway load | Configurable `GATEWAY_VUS` |
| `simulate-fbl` / `simulate-goat` / `simulate-plinko` / `simulate-crash-revenue` / `simulate-chickick` | Revenue simulation — stake until `TOTAL_STAKE_TARGET` | BO-driven |
| `simulate-crash` | RTP analysis — histogram + strategy table | `TOTAL_ROUNDS=500` |
| `prefetch-tokens` | Pre-login player pool | `PREFETCH_VUS=20` |

**Baseline VU mix** (default 120 VUs): FBL 25% · Goat 25% · Plinko 20% · Crash 30% · WS churn 5%.

**Redline SLA gates:** P95 latency > 3000 ms or gateway error rate > 1% aborts the run; last stable step = MST.

### 12.4 BO Portal Integration

The **Simulation** module in `fe-bo-client-portal` orchestrates K6 jobs from the UI:

| Component | Role |
|-----------|------|
| `SimulationEndpoints` | REST API — `GET/POST /api/simulation/jobs`, cancel, CSV export |
| `K6SimulationRunner` | Spawns `run.sh {scenario}` as child process; streams stdout for progress |
| `SimulationResultParser` | Parses `gateway_summary.json`, `revenue_summary.json`, `summary.json` |
| `SimulationConstants` | Maps game IDs → K6 scenarios (`FBL001` → `simulate-fbl`, etc.) |

**Supported revenue-simulation games:**

| Game ID | Title | K6 scenario |
|---------|-------|-------------|
| `FBL001` | Football Legend | `simulate-fbl` |
| `GSS001` | Goat Soccer | `simulate-goat` |
| `PS001` | Plinko Strategy | `simulate-plinko` |
| `RS001` | Rocket Shoot | `simulate-crash-revenue` |
| `CHK001` | Chickick | `simulate-chickick` |

Traffic profiles (`LOW`, `NORMAL`, `HIGH`, `SPIKE`, `FAST`, etc.) control VU count, think time, and session size. Reports include stake, payout, GGR, RTP, and custom K6 metrics; CSV export for audit.

**Runtime data** (Docker): persist `simulation-data/{reports,tokens,jobs}` across image rebuilds; override via `SIMULATION_DATA_PATH`.

### 12.5 Operational Notes

| Rule | Detail |
|------|--------|
| Dedicated agents | Run only under `LOAD_TEST_AGENT` — not production agent wallets |
| Config sync | `GATEWAY_URL` in `.env.config` must match `Api:BaseUrl` in appsettings |
| Min sample size | Revenue simulation requires ≥ 1000 spins (`SimulationConstants.MinSpins`) |
| Crash / Plinko caps | Lower VU caps (20) due to round latency (~30–60 s/round for crash revenue) |
| Local workflow | `cp .env.config.example .env.config` → `./setup_players.sh` → `./run.sh prefetch-tokens` → `./run.sh smoke` |

---

## 13. Technology Summary

| Layer | Technologies |
|-------|--------------|
| Orchestration | EKS `devops-when001-prod-eks`, Helmfile, omnibus chart (OCI ECR) |
| Languages | Rust (GWS, GCS), Kotlin (GSS), C# / Blazor (GFE) |
| RPC | gRPC / Protobuf |
| Data cluster | PostgreSQL RDS, Redis/Valkey, Elasticsearch, **ClickHouse** |
| Events | Kafka (VM cluster, `192.168.60.0/24`) |
| Object storage | S3 (`s3-be-upload`) |
| Secrets | SOPS (`default_secrets.yaml`) |
| Ingress | nginx-ingress, `base_be_domain: anubis.biz` |
| Load testing | Grafana k6 (`fe-bo-client-portal/tools/k6-gateway`) |

---

## 14. Decision Log

| # | Decision | Rationale |
|---|----------|-----------|
| 1 | GWS / GCS / GSS repo split | Independent release cadence |
| 2 | `devops-hennessy` sole infra | One Helmfile prod path |
| 3 | RDS + Redis + ES + ClickHouse data cluster | Matches prod helmfile wiring; CH split by service role |
| 4 | Rust for GCS | Latency and CCU |
| 5 | Kotlin for GSS | Integrations, promotions, support CRUD |
| 6 | Wallet ≠ Ledger | Speed vs audit integrity |
| 7 | K6 via real API gateway | Prod-faithful auth, routing, and game flows — not in-cluster mocks |
| 8 | K6 in BO portal image | Operators trigger revenue simulation without a separate runner fleet |

---

## 15. Review Checklist

| # | Check | Pass? |
|---|-------|-------|
| 1 | All prod Helm releases in Appendix B are deployed and healthy | |
| 2 | Socket Gateway scaled with Redis pub/sub enabled | |
| 3 | Kafka consumers (`be-game-history`, `be-analytics`) lag < SLA | |
| 4 | RDS connections within limit (Proxy / pool sizing) | |
| 5 | SOPS secrets rotated; no plaintext in git | |
| 6 | NetworkPolicy egress limited to data subnet | |
| 7 | K6 smoke passes against target environment (`./run.sh smoke`) | |
| 8 | Load-test agents isolated from production agent wallets | |
| 9 | Duplicate services (auth, payment) have a documented owner | |
| 10 | ClickHouse + ES projections match Kafka event schema | |

---


## Appendix A — Glossary

| Term | Meaning |
|------|---------|
| **GWS** | Game Gateway — `gws/` — api-gateway, socket-gateway |
| **GCS** | Game Core Services — `gcs/` — games, wallet, ledger |
| **GSS** | Game Support — `gss/` — auth, promotions, history, analytics |
| **BE** | Backend Helm release prefix (`be-*`) |
| **FE** | Frontend Helm release prefix (`fe-*`) |
| **CCU** | Concurrent connected users |
| **RDS** | AWS managed PostgreSQL |
| **Valkey** | Redis-compatible cluster used in prod |
| **GFE** | Frontend — `gfe/` — player portals, admin UI, BO client portal |
| **K6** | Grafana load-testing tool; gateway harness in `fe-bo-client-portal` |
| **MST** | Maximum Sustainable Throughput — last stable step before redline abort |
| **ClickHouse** | Columnar OLAP — `game-history-service` (events), `analytics-service` (reports) |

---

## Appendix B — Helm Release Index

| Release | Plane | Prod |
|---------|-------|------|
| `be-api-gateway` | GWS | Yes |
| `be-socket-gateway` | GWS | Yes |
| `be-auth` | GSS | Yes |
| `be-game-management` | GCS | Yes |
| `be-wallet` | GCS | Yes |
| `be-game-slot-343-goat-soccer` | GCS | Yes |
| `be-game-slot-5x5-soccer-legend` | GCS | Yes |
| `be-game-plinko-pl-1` | GCS | Yes |
| `be-crash-game-cr-1` | GCS | Yes |
| `be-instant-game-in-1` | GCS | Yes |
| `be-game-history` | GSS | Yes |
| `be-analytics` | GSS | Yes |
| `be-upload` / `s3-be-upload` | GSS | Yes |
| `be-promotion` | GSS | **No** — planned |
| `be-ledger` | GCS | **No** — planned |
| `be-anti-fraud` | GCS | **No** — planned |
| `fe-bo-client-portal` | GFE | Yes (includes k6-gateway) |
| `fe-admin-game-platform` | GFE | Yes |
| `fe-game-portal` | GFE | Yes |

---