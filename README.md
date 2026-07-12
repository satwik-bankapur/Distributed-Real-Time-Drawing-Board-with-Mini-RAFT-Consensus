# MiniRAFT — Fault-Tolerant Collaborative Whiteboard

A distributed, fault-tolerant collaborative whiteboard built on a from-scratch implementation of the **RAFT consensus protocol** in **Node.js**. The system maintains a replicated, durable drawing log across a cluster of nodes — surviving leader crashes, quorum loss, divergent logs, and even a full-cluster power-off without losing a committed stroke.

Every strong claim in this README is checked by an automated chaos test (`node test/chaos-test.js`) that kills real containers and reads back the replicated log.

![Whiteboard — this client drew nothing; the sketch arrived via the replicated RAFT log (note "Total Strokes: 0")](docs/whiteboard.png)

![Cluster dashboard — one leader, two followers, identical logs on all three replicas](docs/dashboard.png)

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [How It Works](#how-it-works)
  - [Leader Election](#leader-election)
  - [Log Replication](#log-replication)
  - [Commit & Broadcast](#commit--broadcast)
  - [Persistence & Recovery](#persistence--recovery)
  - [Fault Tolerance](#fault-tolerance)
- [API Reference](#api-reference)
- [Verification Results](#verification-results)
- [Notable Bugs Fixed Along the Way](#notable-bugs-fixed-along-the-way)
- [Tech Stack](#tech-stack)

---

## Overview

MiniRAFT runs 5 Docker containers forming a fully self-healing cluster:

| Container | Role | Port |
|-----------|------|------|
| `replica1` | RAFT consensus node | 4001 |
| `replica2` | RAFT consensus node | 4002 |
| `replica3` | RAFT consensus node | 4003 |
| `gateway`  | WebSocket hub + leader router | 3000 |
| `frontend` | Nginx serving the React-less canvas UI | 8080 |

Clients draw on a shared canvas. Every stroke is forwarded to the current RAFT leader, replicated across the majority of nodes, committed, and broadcast back to all connected clients — guaranteeing consistency even if a node crashes mid-operation.

---

## Architecture

```
Browser (Canvas + WebSocket)
        │
        ▼
  Nginx :8080  ──/ws──▶  Gateway :3000  ──stroke──▶  Leader Replica
                │                                          │
                └──/api/*──▶  Gateway :3000              AppendEntries
                                    ▲                      │
                              commit-batch        Replica2 / Replica3
                              broadcast ──────▶  Browser
```

```mermaid
graph TD
    Browser["Browser (Canvas + WS)"]
    Nginx["Nginx :8080"]
    GW["Gateway :3000"]
    R1["Replica1 :4001"]
    R2["Replica2 :4002"]
    R3["Replica3 :4003"]

    Browser --> Nginx
    Nginx -->|"/ws"| GW
    Nginx -->|"/api/*"| GW
    GW -->|"stroke → leader"| R1
    R1 -->|"AppendEntries"| R2
    R1 -->|"AppendEntries"| R3
    R1 -->|"commit-batch"| GW
    GW -->|"broadcast"| Browser
```

---

## Features

- ✅ **RAFT consensus** — Leader election, log replication, and safe commit with majority quorum
- ✅ **Durable state** — Term, vote, and log persisted per node; a full-cluster restart recovers every committed stroke
- ✅ **Safety under partition-like failures** — No commit without quorum; a deposed leader's uncommitted entries are truncated on rejoin
- ✅ **Real-time collaborative canvas** — Multi-client drawing synchronized via WebSocket
- ✅ **Automatic failover** — New leader elected within 2–3 terms after a crash; a no-op entry commits prior-term entries immediately
- ✅ **Log catch-up** — Rejoining nodes sync missed entries via `/sync-log`
- ✅ **Automated chaos test** — 9 fault-injection scenarios against real containers (`test/chaos-test.js`)
- ✅ **Cluster dashboard** — Live view of replica roles, terms, log lengths, and event stream
- ✅ **Stroke batching** — Gateway batches strokes (up to 64) every 12ms for throughput
- ✅ **Duplicate suppression** — Gateway deduplicates committed entries by log index
- ✅ **Health checks** — Docker healthchecks on all services; gateway starts only after all replicas are healthy

---

## Project Structure

```
.
├── docker-compose.yml        # 5-service stack with health checks and networking
│
├── replica/                  # RAFT node image — built once, run 3× (config via env vars)
│   ├── Dockerfile            # Node.js 20 Alpine
│   ├── package.json
│   └── server.js             # Full RAFT implementation + persistence (~470 lines)
│
├── gateway/
│   ├── Dockerfile            # Node.js 20 Alpine
│   ├── package.json          # express, ws, axios, cors
│   └── server.js             # WebSocket hub + leader routing (~320 lines)
│
├── frontend/
│   ├── Dockerfile            # Nginx Alpine
│   ├── nginx.conf            # WS proxy + API rewrite + static serving
│   ├── index.html            # Collaborative whiteboard (canvas + WS client)
│   └── dashboard.html        # Cluster monitoring dashboard
│
├── docs/                     # Screenshots used in this README
│
└── test/
    └── chaos-test.js         # 9-phase automated fault-injection test (no dependencies)
```

---

## Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Docker Compose v2)

### Run the Cluster

```bash
# Build images and start all 5 containers in detached mode
docker compose up --build -d

# Follow logs (optional)
docker compose logs -f
```

### Access

| UI | URL |
|----|-----|
| **Collaborative Whiteboard** | http://localhost:8080 |
| **Cluster Dashboard** | http://localhost:8080/dashboard |
| **Gateway Status API** | http://localhost:3000/status |
| **Replica Status** | http://localhost:4001/status — 4002 — 4003 |

### Stop the Cluster

```bash
docker compose down
```

### Run the Automated Chaos Test

Requires Node 18+ on the host, no npm install needed. Start from a clean
slate so the log-content assertions hold:

```bash
docker compose down -v && docker compose up --build -d
node test/chaos-test.js
```

Nine phases of real fault injection: initial election → replication to all 3
nodes → **kill the live leader** → failover to a higher term → writes with a
2/3 majority → rejoin catch-up → **no commit without quorum** (leader alone
accepts entries but never commits) → **divergent-log truncation** (the deposed
leader discards its uncommitted entries and adopts the majority's log) →
**full-cluster restart** (every committed stroke recovered from disk).
Assertions read actual stroke content back from each replica's `/log`.

### Kill a Node Manually

```bash
# Simulate replica2 failure
docker compose stop replica2

# Watch failover in the dashboard, then bring it back
docker compose start replica2
```

---

## How It Works

### Leader Election

- Each follower waits a **randomized timeout** (1500–3000ms) before starting an election
- A **bucket offset** (0 / 100 / 200ms, based on replica ID) staggers elections to reduce split votes
- On timeout, a node increments its term, becomes a candidate, and broadcasts `RequestVote` RPCs
- **Early promotion**: the leader is declared as soon as a **majority** responds — without waiting for all peers
- On election win, an **immediate synchronous heartbeat** (`AppendEntries`) is sent to assert authority and suppress competing elections
- **Exponential backoff** (up to 1500ms) is applied after failed elections

### Log Replication

- The gateway forwards client strokes to the known leader via `POST /strokes`
- The leader appends entries to `raftLog[]` and fans out `AppendEntries` RPCs to all peers every **300ms heartbeat**
- Peers validate `prev_log_index` / `prev_log_term` for consistency
- On conflict, peers return a `conflict_index` and trigger a catch-up via `POST /sync-log`
- The leader sends entries in **chunks of 64** to stay within a single round-trip

### Commit & Broadcast

1. Leader advances `commitIndex` once a **majority** of peers have `matchIdx >= n`
2. Committed entries are pushed to the gateway via `POST /commit-batch`
3. The gateway deduplicates by log index and **broadcasts** strokes to all WebSocket clients
4. New clients receive the full committed log on connection (canvas replay)

### Persistence & Recovery

- Each replica persists RAFT durable state to a Docker volume: `meta.json` (current term + vote, written synchronously *before* acting on them, per the RAFT safety rules) and `log.json` (the full log, flushed atomically via temp-file rename)
- On boot a node reloads its persisted term, vote, and log, then rejoins as a follower; `commit_index` is volatile per the RAFT spec and is re-established by the leader's first commit
- On winning an election the leader appends a **no-op entry** — since RAFT only counts replicas for entries of the *current* term (§5.4.2), this is what lets a fresh leader commit everything it inherited, including after a full-cluster restart
- Honest trade-off: log flushes are debounced by 250ms (group commit). A hard kill inside that window can lose the tail on *that node* — committed data is only at risk if a **majority** dies inside the same 250ms window. `docker compose down -v` wipes the volumes for a clean slate.

### Fault Tolerance

| Scenario | Behaviour |
|----------|-----------|
| Leader crash | Followers time out → new election → new leader in ~2–3 terms |
| Follower crash & rejoin | Rejoining node receives missed entries via `/sync-log` |
| Quorum loss (2 of 3 down) | Leader keeps accepting entries but **never commits them** — no lost-update anomaly |
| Deposed leader rejoins with divergent log | Uncommitted entries from the old term are truncated; node adopts the majority's log |
| Full-cluster restart | All nodes reload persisted logs; new leader's no-op entry re-commits the drawing |
| Split vote | Staggered timeouts + backoff ensure convergence in next term |

---

## API Reference

### Replica Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/status` | Node role, term, log length, commit index |
| `GET` | `/log` | Committed log entries (visible strokes) |
| `POST` | `/strokes` | Accept stroke batch from gateway (leader only) |
| `POST` | `/clear` | Append a canvas-clear marker (leader only) |
| `POST` | `/append-entries` | RAFT AppendEntries RPC (doubles as heartbeat when empty) |
| `POST` | `/request-vote` | RAFT RequestVote RPC |
| `POST` | `/sync-log` | Return committed entries from a given index (leader only) |

### Gateway Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/status` | Gateway state: current leader, connected clients |
| `GET` | `/dashboard-data` | Aggregated cluster metrics for dashboard |
| `POST` | `/commit-batch` | Receive committed entries from leader |
| `POST` | `/notify-leader` | Leader registration after election |
| `POST` | `/clear` | Broadcast canvas-clear to all clients |
| `WS` | `/ws` | WebSocket endpoint for browser clients |

---

## Verification Results

Produced by `node test/chaos-test.js` against a live cluster:

| Test | Result |
|------|--------|
| Initial leader election | ✅ Single leader elected |
| Log replication (3 nodes) | ✅ All replicas converge on identical log content, fully committed |
| Leader kill → failover | ✅ New leader elected in a higher term |
| Writes with 2/3 majority | ✅ Strokes committed while one node is down |
| Node rejoin → catch-up | ✅ Rejoined node syncs to full cluster consistency |
| No commit without quorum | ✅ Lone leader appended 5 entries; commit index never moved |
| Divergent-log truncation | ✅ Deposed leader discarded uncommitted entries, adopted majority log |
| Full-cluster restart | ✅ All committed strokes recovered from disk on all 3 nodes |
| Gateway leader tracking | ✅ Gateway re-routes to the new leader |

<details>
<summary>Actual test transcript</summary>

```
▶ Initial leader election
  PASS  Initial leader election — replica3 is leader in term 1

▶ Log replication (3 nodes)
  PASS  Log replication (3 nodes) — all replicas identical at log_length=11, fully committed

▶ Failover after killing leader (replica3)
  PASS  Failover after killing leader (replica3) — replica2 elected in term 2

▶ Writes with 2/3 majority
  PASS  Writes with 2/3 majority — batch B committed by 2 nodes while replica3 was down

▶ Rejoin + catch-up (replica3)
  PASS  Rejoin + catch-up (replica3) — replica3 synced batches A+B, full cluster consistent

▶ No commit without quorum
  PASS  No commit without quorum — leader appended 5 entries alone but commit_index stayed at 21

▶ Divergent-log truncation on rejoin
  PASS  Divergent-log truncation on rejoin — replica2 discarded its 5 uncommitted entries and adopted batch D

▶ Full-cluster restart durability
  PASS  Full-cluster restart durability — all 3 replicas recovered A=10, B=10, D=5 from disk (log_length=30)

▶ Gateway leader tracking
  PASS  Gateway leader tracking — gateway routes to http://replica1:4001

9/9 checks passed. Consensus, safety, and durability verified. ✔
```

</details>

---

## Notable Bugs Fixed Along the Way

**Nginx API proxy 404** — when `proxy_pass` uses a variable, nginx does not
auto-strip the location prefix. Fixed with an explicit rewrite:

```nginx
location /api/ {
    rewrite ^/api/(.*) /$1 break;
    proxy_pass http://$gateway_upstream;
}
```

**Election race condition** — the original code used `Promise.allSettled` and
counted votes only after *all* peers responded. During that wait, a
`RequestVote` from a competing candidate could step this node down, discarding
an already-won election. Fixed by promoting immediately inside the per-peer
callback the moment a majority is reached.

**Split-vote oscillation** — with the leader dead, the two survivors kept
stealing leadership from each other: the new leader's first heartbeat arrived
*after* the voter's election timer expired. Fixed with a wider timeout range
(1500–3000ms instead of 500–800ms), an ID-based bucket offset (0/100/200ms) to
stagger elections, and exponential backoff after failed elections.

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Consensus | Custom RAFT (Node.js) |
| Backend runtime | Node.js 20 (Alpine) |
| HTTP / RPC | Express 4 + Axios |
| WebSocket | `ws` v8 |
| Frontend | Vanilla HTML5 Canvas + WebSocket API |
| Reverse proxy | Nginx Alpine |
| Containerisation | Docker Compose v2 |

---

> **Course Context:** Built as a mini-project for a Cloud Computing / Distributed Systems course to demonstrate practical fault-tolerance using consensus protocols.
