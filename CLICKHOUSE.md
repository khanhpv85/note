# ClickHouse — Hennessy Cheat Sheet

Dev container: `clickhouse-dev` (`gif/hennessy/docker-compose.dev.yml`)
Staging container: `clickhouse-stg` (`gif/hennessy/docker-compose.stg.yml`)

## Endpoints

| Context | HTTP | Native TCP |
|---|---|---|
| Develop host | `localhost:8123` | `localhost:9123` |
| Other host → develop | `192.168.249.32:8123` | `192.168.249.32:9123` |
| Docker on `dev-internal` | `clickhouse-dev:8123` | `clickhouse-dev:9000` |
| Staging host | `localhost:8124` | `localhost:9124` |

## Users (dev)

| User | Password | Scope |
|---|---|---|
| `analytics_user` | `clickhouse_dev_2025` | admin (access management); also used for `analytics_stg` / `game_history_stg` on dev |
| `game_history_user` | `clickhouse_dev_2025` | `game_history.*` |

Staging passwords come from `.env` (`CLICKHOUSE_PASSWORD`, default `ClickHouseStg!2025#Secure`).

---

## Test connectivity from another host

```bash
# Port reachability
nc -vz 192.168.249.32 8123     # HTTP
nc -vz 192.168.249.32 9123     # native TCP

# Ping endpoint (no auth)
curl -s http://192.168.249.32:8123/ping
# expect: Ok.
```

## Authenticated queries over HTTP

```bash
# Admin
curl -s 'http://192.168.249.32:8123/' \
  --user 'analytics_user:clickhouse_dev_2025' \
  --data-binary 'SELECT version(), currentUser()'

# game-history service user
curl -s 'http://192.168.249.32:8123/' \
  --user 'game_history_user:clickhouse_dev_2025' \
  --data-binary 'SELECT 1'

# Tables visible to the service
curl -s 'http://192.168.249.32:8123/' \
  --user 'game_history_user:clickhouse_dev_2025' \
  --data-binary 'SHOW TABLES FROM game_history'

# Mimic the service JDBC URL (jdbc:clickhouse://<host>:8123/game_history)
curl -s 'http://192.168.249.32:8123/?database=game_history' \
  --user 'game_history_user:clickhouse_dev_2025' \
  --data-binary 'SELECT 1'
```

## clickhouse-client (native protocol)

```bash
# Via local Docker (no install needed)
docker run --rm -it clickhouse/clickhouse-server:25.12-alpine clickhouse-client \
  --host 192.168.249.32 --port 9123 \
  --user game_history_user --password clickhouse_dev_2025 \
  -q "SELECT count() FROM game_history.game_history_events"

# Inside the dev container
docker exec -it clickhouse-dev clickhouse-client \
  --user analytics_user --password clickhouse_dev_2025
```

---

## Inspect databases / users / tables

```bash
docker exec clickhouse-dev clickhouse-client \
  --user analytics_user --password clickhouse_dev_2025 \
  -q "SELECT name FROM system.databases"

# SHOW USERS LIKE is invalid — query system.users instead
docker exec clickhouse-dev clickhouse-client \
  --user analytics_user --password clickhouse_dev_2025 \
  -q "SELECT name FROM system.users"

docker exec clickhouse-dev clickhouse-client \
  --user analytics_user --password clickhouse_dev_2025 \
  -q "SHOW TABLES FROM game_history"

# Table sizes
docker exec clickhouse-dev clickhouse-client \
  --user analytics_user --password clickhouse_dev_2025 \
  -q "SELECT database, table, formatReadableSize(sum(bytes_on_disk)) AS size
      FROM system.parts WHERE active GROUP BY database, table ORDER BY sum(bytes_on_disk) DESC"
```

---

## Apply staging DB names on dev (`game_history_stg`, `analytics_stg`)

Same admin user `analytics_user` — no separate SQL users. On an existing volume:

```bash
cd gif/hennessy
./clickhouse/scripts/apply-staging-databases.sh
```

Verify:

```bash
docker exec clickhouse-dev clickhouse-client \
  --user analytics_user --password clickhouse_dev_2025 \
  -q "SELECT name FROM system.databases WHERE name LIKE '%_stg'"

docker exec clickhouse-dev clickhouse-client \
  --user analytics_user --password clickhouse_dev_2025 \
  -q "SHOW TABLES FROM game_history_stg"
```

Service connection (staging names on dev host):

```bash
CLICKHOUSE_URL=jdbc:clickhouse://localhost:8123/game_history_stg
CLICKHOUSE_DATABASE=game_history_stg
CLICKHOUSE_USER=analytics_user
CLICKHOUSE_PASSWORD=clickhouse_dev_2025
```

---

## Apply game-history DB / user / tables

On an existing volume (init scripts only run on an empty `data-dev`):

```bash
cd gif/hennessy

# Dev (defaults: analytics_user / clickhouse_dev_2025)
./clickhouse/scripts/apply-game-history.sh

# Staging — MUST pass the staging admin password
CLICKHOUSE_ADMIN_PASSWORD='ClickHouseStg!2025#Secure' \
  ./clickhouse/scripts/apply-game-history.sh clickhouse-stg
```

Staging gotcha: `00-create-game-history.sql` hardcodes the dev password for `game_history_user`. After applying on staging, fix it:

```bash
docker exec clickhouse-stg clickhouse-client \
  --user analytics_user --password 'ClickHouseStg!2025#Secure' \
  -q "ALTER USER game_history_user IDENTIFIED WITH plaintext_password BY 'ClickHouseStg!2025#Secure'"
```

## Apply a single migration manually

```bash
docker exec -i clickhouse-dev clickhouse-client \
  --user analytics_user --password clickhouse_dev_2025 \
  --multiquery < clickhouse/migrations/game-history/01-create-game-history-events.sql
```

## Sync migrations from service repos

```bash
# Copies Flyway SQL from gps/game-history-service + analytics into gif/hennessy
gif/hennessy/clickhouse/migrations/sync-from-services.sh
```

---

## Service connection strings

| Service | URL |
|---|---|
| game-history (host run) | `jdbc:clickhouse://localhost:8123/game_history` |
| game-history (Docker dev) | `jdbc:clickhouse://clickhouse-dev:8123/game_history` |

```bash
# .env / .env.dev
CLICKHOUSE_USER=game_history_user
CLICKHOUSE_PASSWORD=clickhouse_dev_2025
CLICKHOUSE_DATABASE=game_history
```

---

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `nc` timeout / refused | Container down, wrong IP, or firewall — `docker ps`, `ufw status` |
| `/ping` Ok but query fails code 516 `AUTHENTICATION_FAILED` | Wrong user/password — staging uses stg password, not `clickhouse_dev_2025` |
| Code 81 `UNKNOWN_DATABASE: game_history` | DB never created — run `apply-game-history.sh` |
| Works on server, not remote | Port bound to `127.0.0.1` only, or network firewall between hosts |
| `game_history` missing after restart | Init only runs on empty volume — apply script handles existing volumes |
| `SHOW USERS LIKE '...'` syntax error | Not supported — use `SELECT name FROM system.users WHERE name = '...'` |

## Logs

```bash
docker logs --tail 100 clickhouse-dev
# Server logs (bind mount)
tail -100 gif/hennessy/clickhouse/logs-dev/clickhouse-server.log
tail -100 gif/hennessy/clickhouse/logs-dev/clickhouse-server.err.log
```
