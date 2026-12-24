<div align="center">

# Grafana-Candor — Cacti-to-Grafana NOC Metrics Bridge

**Production-ready, Dockerized telemetry pipeline that auto-discovers switch interfaces from Cacti over HTTP/HTTPS, stores idempotent time-series metrics in InfluxDB v2, and auto-provisions real-time NOC Grafana wallboards — with zero direct MySQL or RRD access.**

![Docker Compose](https://img.shields.io/badge/Docker-Compose%20v2-2496ED?logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12--slim-3776AB?logo=python&logoColor=white)
![InfluxDB](https://img.shields.io/badge/InfluxDB-v2%20(Flux)-22ADF6?logo=influxdb&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-Auto--Provisioned-F46800?logo=grafana&logoColor=white)
![Network](https://img.shields.io/badge/NOC-Core%20%26%20Peering-22C55E)

</div>

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Key Features](#key-features)
- [Provisioned Grafana Dashboards](#provisioned-grafana-dashboards)
- [Repository Structure](#repository-structure)
- [Quick Start](#quick-start)
- [Environment Variables](#environment-variables)
- [Configuration (`poller/config.yml`)](#configuration-pollerconfigyml)
- [InfluxDB Data Schema](#influxdb-data-schema)
- [Operations & Maintenance](#operations--maintenance)
- [Troubleshooting](#troubleshooting)
- [Security](#security)

---

## Overview

**Grafana-Candor** bridges legacy **Cacti (0.8.x / 1.x)** graphs to modern **Grafana** observability dashboards using only Cacti's web CSV export endpoint (`graph_xport.php`). It is built for ISP and NOC operations teams who need fast, uncluttered visibility into core peering, CDN, MPLS, and upstream links without touching Cacti's database or filesystem.

### What It Solves

- **No DB / RRD coupling:** Authenticates over HTTP/HTTPS using a standard view-only Cacti account.
- **Automatic port discovery:** Scans Cacti trees across pagination boundaries and automatically picks up newly added switch interfaces.
- **Signal over noise:** Excludes `free` / `unused` / `shutdown` ports and skips idle zero-traffic interfaces from both polling and Grafana wallboards.
- **NOC-ready out of the box:** Three auto-provisioned dashboards load immediately inside **Dashboards → NOC** on first boot.

---

## Architecture

```mermaid
flowchart LR
    subgraph Cacti["Cacti Server (HTTP/HTTPS)"]
        A1["graph_view.php<br/>Auth & Tree Discovery"]
        A2["graph_xport.php<br/>CSV Time-Series Export"]
    end

    subgraph Stack["Docker Compose Stack (cacti-net)"]
        P["cacti-poller<br/>Python 3.12 · ThreadPoolExecutor (8)"]
        I[("InfluxDB v2<br/>org: candor · bucket: cacti_metrics")]
        G["Grafana (127.0.0.1:3005→3000)<br/>Auto-Provisioned Flux Datasource & Dashboards"]
    end

    NOC["NOC Wallboard &<br/>Reverse Proxy"]

    P -- "1. Session Auth & Discovery" --> A1
    P -- "2. Concurrent CSV Poll" --> A2
    P -- "3. Idempotent Batch Write" --> I
    G -- "4. Flux Queries" --> I
    NOC -- "HTTP :3005" --> G
```

All three containers communicate over the internal Docker bridge network **`cacti-net`**. Host ports are bound strictly to loopback — Grafana on **`127.0.0.1:3005`** (container `:3000`, behind a reverse proxy) and InfluxDB on **`127.0.0.1:8086`** (container `:8086`) — so neither service is exposed directly to the public internet.

---

## Tech Stack

| Layer | Technology | Role |
| --- | --- | --- |
| **Orchestration** | Docker & Docker Compose v2 | Multi-service container lifecycle, healthchecks, named volumes, internal bridge network |
| **Poller Runtime** | Python `3.12-slim` (non-root user) | Lightweight, hardened container running `poller/cacti_poller.py` |
| **HTTP & Auth** | `requests`, `urllib3` | Persistent `Session`, HTTP connection pooling, CSRF-aware login, retry/backoff |
| **Config & Parsing** | `PyYAML`, `csv`, `python-dateutil`, `zoneinfo` | Hot-reloaded YAML config, dynamic Cacti CSV parsing, timezone-aware UTC conversion |
| **Concurrency** | `concurrent.futures.ThreadPoolExecutor` | Bounded parallel polling across hundreds of switch ports inside each 60s window |
| **Time-Series DB** | InfluxDB `2.x` (`influxdb:2`) + `influxdb-client` | Idempotent writes at exact CSV timestamps, Flux query engine, retention & aggregation |
| **Visualization** | Grafana (`grafana/grafana:latest`) | Auto-provisioned Flux datasource and JSON dashboards in the `NOC` folder |
| **Observability** | Structured logfmt logging (ISO-8601 UTC) | Clean machine- and human-readable container logs via `docker compose logs` |

---

## Key Features

### Intelligent Cacti Integration
- **Cacti 0.8.x & 1.x compatible:** Authenticates via `graph_view.php` (works even when Apache returns `404` on bare `/cacti` or restricts `index.php` for view-only users).
- **URL normalization:** Strips query strings, fragments, trailing slashes, and `.php` filenames from `CACTI_BASE_URL` automatically using `urllib.parse`.
- **CSRF & session resilience:** Extracts hidden form inputs (including `__csrf_magic` and JS `csrfMagicToken`), detects HTML/login redirects automatically, and re-authenticates with a thread-safe lock + generation counter.
- **Dynamic CSV parsing:** Locates the `"Date"` header row regardless of preceding metadata lines (`Title:`, `Vertical Label:`, `Step:`, etc.), handles UTF-8 BOM and trailing commas, sanitizes field keys, skips `NaN`/empty values, and logs a 200-char body preview on parse errors.

### Auto-Discovery & Noise Filtering
- **Tree-based auto-discovery:** Crawls Cacti's `tree_id=2` directory and follows all `page=N` pagination links on large switches.
- **Boundary-aware matching:** Prevents false positives (e.g., `10.1.4.22` will not match `10.1.4.222`/`10.1.4.226`, and `SIFY-MIX-SW` will not match `oldSIFY-MIX-SW`).
- **Clean port labels:** Unescapes HTML entities (`&amp;`), collapses whitespace, removes redundant switch/IP/`Traffic` prefixes, falls back to CSV `"Title:"` when `<img>` alt text is blank, and deduplicates collisions per switch.
- **Title & idle filtering:** Excludes ports matching `exclude_title_patterns` (`free`, `unused`, `shutdown`, `query_ifAlias`) and skips zero-traffic/`NaN` ports below `min_active_bps` (`1000` bps / `1 Kbps`). Skipped ports are cached in memory and automatically re-checked every `idle_recheck_seconds` (`1800s` / 30 min) in case a port comes online later.

### Performance & Reliability
- **Concurrent polling:** Polls 400+ graphs in parallel using `ThreadPoolExecutor(max_workers=8)` with connection pooling (`HTTPAdapter`), finishing cycles well within `POLL_INTERVAL_SECONDS=60`.
- **Backfill + incremental writes:** First poll per graph backfills full 24h CSV history; subsequent polls write only the recent window in bounded synchronous batches (`5,000` points/batch).
- **Idempotent timestamps:** Exact UTC timestamps (`WritePrecision.S`) guarantee overlapping lookback windows never create duplicate points.
- **Hot-reload config:** Editing `poller/config.yml` reloads devices, filters, and manual graphs automatically on the next cycle — no image rebuild or container restart required.
- **Graceful shutdown:** Handles `SIGINT`/`SIGTERM` cleanly via `threading.Event` and closes HTTP sessions and InfluxDB clients cleanly.

---

## Provisioned Grafana Dashboards

All dashboards are auto-provisioned into **Dashboards → NOC** and bound to the `InfluxDB-Candor` Flux datasource (`uid: influxdb-candor`).

### 1. Core Network (`core_network.json` · `uid: candor-core-network`)
Dedicated executive/NOC view monitoring **12 critical peering, upstream, and CDN links** with `30s` auto-refresh, 12 top summary stat cards, and a 3-column mirrored `Inbound` (green) / `Outbound` (amber) grid:

| Group | Label | Switch |
| --- | --- | --- |
| Upstream & Google Peering | `ILL-TATA` | `GK-INTERNET-SW` |
| Upstream & Google Peering | `Google-PNI` | `GK-MIX-PEERING` |
| Upstream & Google Peering | `Google-CDN` | `GK-MIX-PEERING` |
| Core Peering & CDN | `H8-Peering` | `GK-MIX-PEERING` |
| Core Peering & CDN | `Akamai` | `GK-H8-PEERING-SW` |
| Core Peering & CDN | `Netflix` | `GK-MIX-PEERING` |
| Amazon Peering | `Amazon (Port-8)` | `GK-MIX-PEERING` |
| Amazon Peering | `Amazon (Port-9)` | `GK-MIX-PEERING` |
| Akamai MPLS-2 Distribution | `Akamai (Port-10)` – `Akamai (Port-13)` | `GK-MIX-PEERING` |

### 2. Core Switches All-Ports Wallboard (`candor_noc_wallboard.json` · `uid: candor-noc-wallboard`)
Multi-switch wallboard covering all **6 core peering & MPLS switches** with:
- Cascading `$device` and dynamic active-only `$port` (`> 1 Kbps` in the selected time range) template variables.
- **Top 10 Busiest Ports** table with gradient saturation gauge bars (`bps`).
- **Total Peering & MPLS Inbound / Outbound** aggregate stat panels.
- Collapsible per-switch rows displaying 4-per-row active port graphs sorted busiest-first:
  - `GK-H8-PEERING-SW` · `GK-INTERNET-SW` · `GK-MIX-PEERING` · `SIFY-MIX-SW` · `MPLS-SIFY-POP` · `MPLS-VSB-`

### 3. Single-Link Deep Dive (`cacti_traffic.json` · `uid: cacti-noc-traffic`)
Focused diagnostic view with:
- `$graph_name` Flux dropdown (`schema.tagValues`).
- **Current / Peak Inbound & Outbound** stat panels.
- Mirrored **Inbound / Outbound** time-series panel (`bps`, clean `displayName` overrides, multi-line tooltip, `Last`/`Mean`/`Max`/`Min` table legend).
- **All Exported Series (Raw)** panel (`${__field.name}`) for non-traffic Cacti templates (CPU, latency, errors, discards).

---

## Repository Structure

```text
Grafana-Candor/
├── docker-compose.yml                         # 3-service stack (InfluxDB v2, Grafana, Cacti poller)
├── .env.example                               # Documented environment variable template
├── .gitignore                                 # Excludes .env, Python caches, logs, OS/IDE files
├── README.md                                  # Project documentation
├── poller/
│   ├── Dockerfile                             # Hardened Python 3.12-slim non-root image
│   ├── requirements.txt                       # Pinned Python dependencies
│   ├── config.yml                             # Discovery filters, target switches & manual graphs
│   └── cacti_poller.py                        # Auth, discovery, concurrent CSV poller & writer
└── grafana/
    └── provisioning/
        ├── datasources/
        │   └── influxdb.yml                   # Auto-provisioned InfluxDB v2 Flux datasource
        └── dashboards/
            ├── dashboards.yml                 # Provisions dashboards into the NOC folder
            ├── core_network.json              # 12 critical peering/upstream/CDN links
            ├── candor_noc_wallboard.json      # 6-switch active-ports NOC wallboard
            └── cacti_traffic.json             # Single-link deep-dive dashboard
```

---

## Quick Start

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) or Docker Engine with **Compose v2**
- Network reachability from the Docker host to your Cacti web UI
- A Cacti account with permission to view/export graphs (`graph_view.php` and `graph_xport.php`)

### 1. Clone the repository

```bash
git clone https://github.com/SSRNServices/grafana-candor.git
cd grafana-candor
```

### 2. Create `.env` from `.env.example`

- **Windows (PowerShell):**
  ```powershell
  Copy-Item .env.example .env
  ```
- **Linux / macOS (Bash):**
  ```bash
  cp .env.example .env
  ```

Edit `.env` with your Cacti URL/credentials, a strong InfluxDB password (**8–72 characters**), a random `INFLUX_TOKEN` (32+ chars), and Grafana admin credentials.

### 3. Configure target switches / graphs

Edit `poller/config.yml` with your switch names/IPs (under `devices:`) and/or specific graph IDs (under `graphs:`). Verify `unit_multiplier`:
- Use **`1`** when Cacti exports `bits per second` (check `"Vertical Label:"` in CSV export).
- Use **`8`** only when Cacti exports `bytes per second`.

### 4. Build and start the stack

```bash
docker compose up -d --build
```

### 5. Verify health and ingestion

```bash
docker compose ps
docker compose logs -f cacti-poller
```

Look for clean startup, discovery, and poll logs:

```text
level=INFO logger=cacti_poller msg="Authenticated with Cacti successfully" post_url=http://<cacti-host>/cacti/graph_view.php
level=INFO logger=cacti_poller msg="Auto-discovery completed" total_discovered=... excluded_by_title=...
level=INFO logger=cacti_poller msg="Poll cycle completed" active_ports=... skipped_idle_ports=... points_written=... errors=0
```

### 6. Open Grafana

1. Browse to `http://localhost:3005` (or through your reverse proxy pointing to `127.0.0.1:3005`).
2. Sign in with `GRAFANA_USER` / `GRAFANA_PASS` from `.env`.
3. Open **Dashboards → NOC** and select:
   - **Core Network**
   - **Candor NOC — Core Switches All-Ports Wallboard**
   - **Candor NOC — Cacti Interface Traffic**

---

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `CACTI_BASE_URL` | *(required)* | Root Cacti directory URL (e.g., `http://<cacti-host>/cacti`). Page paths and query strings are stripped automatically. |
| `CACTI_USERNAME` | *(required)* | Cacti username with graph view/export access |
| `CACTI_PASSWORD` | *(required)* | Cacti password |
| `CACTI_VERIFY_SSL` | `true` | Set to `false` only for self-signed/internal TLS certificates |
| `POLL_INTERVAL_SECONDS` | `60` | Poll cadence in seconds (`>= 5`) |
| `DISCOVERY_INTERVAL_SECONDS` | `900` | How often to re-scan Cacti trees for new ports (`>= 60`) |
| `POLL_WORKERS` | `8` | Concurrent worker threads for `graph_xport.php` (`1`–`32`) |
| `DISCOVERY_TREE_ID` | `2` | Root Cacti tree ID used for device discovery |
| `LOOKBACK_SECONDS` | `900` | Export window per poll in seconds (`>= 60`; idempotent overlaps) |
| `CACTI_TIMEZONE` | `Asia/Kolkata` | IANA timezone for naive Cacti CSV timestamps |
| `HTTP_TIMEOUT_SECONDS` | `30` | HTTP and InfluxDB request timeout in seconds |
| `LOG_LEVEL` | `INFO` | Logging verbosity (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |
| `INFLUX_USER` | `admin` | Initial InfluxDB admin username *(first boot only)* |
| `INFLUX_PASS` | *(required)* | Initial InfluxDB admin password (**8–72 chars**, bcrypt limit; *first boot only*) |
| `INFLUX_ORG` | `candor` | InfluxDB organization name |
| `INFLUX_BUCKET` | `cacti_metrics` | InfluxDB bucket name |
| `INFLUX_TOKEN` | *(required)* | Shared admin API token for poller and Grafana provisioning |
| `GRAFANA_USER` | `admin` | Initial Grafana admin username |
| `GRAFANA_PASS` | *(required)* | Initial Grafana admin password |

---

## Configuration (`poller/config.yml`)

```yaml
discovery_filters:
  exclude_title_patterns:
    - "(?i)\\bfree\\b"
    - "(?i)\\bunused\\b"
    - "(?i)\\bshutdown\\b"
    - "(?i)query_ifAlias"
  skip_idle_ports: true
  min_active_bps: 1000         # 1 Kbps threshold
  idle_recheck_seconds: 1800   # Re-check skipped ports every 30 min

devices:
  - name: "CORE-PEERING-SW"
    ip: "10.0.0.1"
    site: "POP-1"
    unit_multiplier: 1
    enabled: true
    # Optional per-device overrides:
    # skip_idle_ports: false
    # min_active_bps: 0

graphs:
  - local_graph_id: 7552
    name: "40G-Uplink"
    site: "POP-2"
    unit_multiplier: 1
    rra_id: 0
```

Changes are detected via SHA-256 digest and hot-reloaded on the next poll cycle.

---

## InfluxDB Data Schema

- **Measurement:** `cacti_graph`
- **Precision:** `s` (exact UTC timestamp from CSV)

| Type | Key | Example |
| --- | --- | --- |
| Tag | `device` | `GK-MIX-PEERING` *(set on auto-discovered switch ports)* |
| Tag | `device_ip` | `10.1.2.122` |
| Tag | `port_name` | `100G PORT- 3 CONNECTED-TO-CDN-GOOGLE-SWITCH PORT` |
| Tag | `graph_id` | `33421` |
| Tag | `graph_name` | Full Cacti graph title |
| Tag | `site` | `GK` |
| Field | `inbound`, `outbound`, ... | Numeric float scaled by `unit_multiplier` |

### Sample Flux Query

```flux
from(bucket: "cacti_metrics")
  |> range(start: -6h)
  |> filter(fn: (r) => r._measurement == "cacti_graph")
  |> filter(fn: (r) => r.device == "GK-MIX-PEERING")
  |> filter(fn: (r) => r._field == "inbound" or r._field == "outbound")
  |> aggregateWindow(every: 5m, fn: mean, createEmpty: false)
```

---

## Operations & Maintenance

```bash
# View container status and health
docker compose ps

# Follow poller logs
docker compose logs -f cacti-poller

# Rebuild and restart only the poller after Python changes
docker compose up -d --build cacti-poller

# Reload Grafana after editing dashboard JSON files
docker compose restart grafana

# Validate Python, JSON, and Compose syntax locally
python -m py_compile poller/cacti_poller.py
python -m json.tool grafana/provisioning/dashboards/core_network.json > /dev/null
docker compose --env-file .env.example config -q

# Full reset (DELETES stored metrics and Grafana state)
docker compose down -v && docker compose up -d --build
```

---

## Troubleshooting

| Symptom | Cause | Resolution |
| --- | --- | --- |
| `passwords must be between 8 and 72 characters long` | `INFLUX_PASS` exceeds InfluxDB v2 bcrypt limit | Shorten `INFLUX_PASS` in `.env` to 8–72 characters, then run `docker compose down -v && docker compose up -d --build`. |
| `401 Unauthorized` writing to InfluxDB | `INFLUX_TOKEN` changed after `influxdb-data` volume was initialized | Match `INFLUX_TOKEN` to original init value, or reset volumes with `docker compose down -v && docker compose up -d --build`. |
| `Could not locate 'Date' header row ... body[:200]=''` | `local_graph_id` does not exist or account lacks export permission | Verify the ID in Cacti's graph URL (`?local_graph_id=...`) and confirm export access. |
| Traffic values are **8× too high** or **8× too low** | Wrong `unit_multiplier` | Check `"Vertical Label:"` in CSV export (`bits per second` → `1`, `bytes per second` → `8`). |
| Raw `{graph_id=..., site=...}` tags appear in tooltips | Missing Grafana `displayName` override | Ensure `byRegexp` overrides (`/^inbound\b/`, `/^outbound\b/`) or `${__field.name}` are set in the panel JSON. |
| SSL certificate verification failure | Internal / self-signed HTTPS cert | Set `CACTI_VERIFY_SSL=false` in `.env` and restart `cacti-poller`. |
| Grafana dashboard JSON updates do not appear | Provisioning cache / file provider interval | Run `docker compose restart grafana` and hard-refresh the browser (`Ctrl+Shift+R`). |

---

## Security

- **Secrets excluded:** `.env` is strictly ignored via `.gitignore` — never commit credentials or API tokens.
- **Least-privilege runtime:** `cacti-poller` runs as an unprivileged system user (`poller`) inside `python:3.12-slim`.
- **Network isolation:** Both Grafana (`127.0.0.1:3005:3000`) and InfluxDB (`127.0.0.1:8086:8086`) are bound strictly to loopback on the host and are never exposed directly to the public internet; inter-service traffic runs over the internal `cacti-net` bridge network.
- **Read-only mounts:** `./poller/config.yml` and `./grafana/provisioning` are bind-mounted read-only (`:ro`).
- **Sign-up disabled:** `GF_USERS_ALLOW_SIGN_UP=false` is enforced on Grafana.

---

<div align="center">
Maintained by <strong>SSRNServices</strong> · Built for reliable 24×7 NOC visibility.
</div>
