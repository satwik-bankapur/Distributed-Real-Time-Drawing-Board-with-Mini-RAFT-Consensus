# MiniRAFT — Collaborative Whiteboard Walkthrough

## Overview

Built a fault-tolerant collaborative whiteboard using the **Mini-RAFT consensus protocol** in **JavaScript (Node.js)**. The system runs 5 Docker containers: 3 RAFT replica nodes, 1 gateway service, and 1 nginx frontend.

## Architecture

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

## Files Created

### Infrastructure
| File | Purpose |
|------|---------|
| [docker-compose.yml](file:///c:/zzz/zProj/CC/docker-compose.yml) | 5-service stack with health checks |
| [replica/Dockerfile](file:///c:/zzz/zProj/CC/replica/Dockerfile) | Node.js 20 Alpine with `--watch` |
| [gateway/Dockerfile](file:///c:/zzz/zProj/CC/gateway/Dockerfile) | Node.js 20 Alpine with `--watch` |
| [frontend/Dockerfile](file:///c:/zzz/zProj/CC/frontend/Dockerfile) | Nginx Alpine serving HTML |
| [frontend/nginx.conf](file:///c:/zzz/zProj/CC/frontend/nginx.conf) | WS proxy + API rewrite + static |

---

### Backend
| File | Purpose |
|------|---------|
| [replica/server.js](file:///c:/zzz/zProj/CC/replica/server.js) | Full RAFT consensus node (~420 lines) |
| [gateway/server.js](file:///c:/zzz/zProj/CC/gateway/server.js) | WebSocket hub + leader routing (~220 lines) |

---

### Frontend
| File | Purpose |
|------|---------|
| [frontend/index.html](file:///c:/zzz/zProj/CC/frontend/index.html) | Collaborative whiteboard with canvas |
| [frontend/dashboard.html](file:///c:/zzz/zProj/CC/frontend/dashboard.html) | Cluster monitoring dashboard |

## RAFT Implementation Details

### Leader Election
- **Timeout**: 1500–3000ms (randomized per node with ID-based bucket offset)
- **Heartbeat**: 300ms interval via periodic `replicateAll()`
- **Early promotion**: Leader is declared as soon as majority is reached (don't wait for all peer responses)
- **Immediate heartbeat**: First `replicateAll()` is `await`ed on promotion to assert authority before peers can start competing elections

### Log Replication
- Leader appends strokes to `raftLog[]`, then replicates via `AppendEntries` to each peer
- Followers validate `prev_log_index` / `prev_log_term` for consistency
- On conflict, followers request catch-up via `/sync-log`

### Commit & Broadcast
- Leader advances `commitIndex` when a majority of peers have `matchIdx >= n`
- Committed entries are pushed to gateway via `/commit-batch`
- Gateway broadcasts to all WebSocket clients

## Key Bugs Fixed

### 1. Nginx API Proxy 404
When using variables in `proxy_pass`, nginx doesn't auto-strip the location prefix. Fixed with explicit `rewrite`:
```nginx
location /api/ {
    rewrite ^/api/(.*) /$1 break;
    proxy_pass http://$gateway_upstream;
}
```

### 2. Election Race Condition
Old code used `Promise.allSettled` and counted votes AFTER all peers responded. During the wait, an incoming `RequestVote` from a competing candidate would `stepDown` this node, losing an already-won election. Fixed by promoting immediately when majority is reached inside the per-peer callbacks.

### 3. Split-Vote Oscillation (2-node scenario)
When the leader dies, the remaining 2 nodes would continuously steal leadership from each other. Root cause: the new leader's first heartbeat arrived AFTER the voter's election timer expired. Fixed with:
- **Wider timeout range** (1500–3000ms vs original 500–800ms)
- **ID-based bucket offset** (0/100/200ms per replica) to stagger elections
- **Backoff after failed elections** (exponential random delay)

## Verification Results

| Test | Result |
|------|--------|
| 3-node initial election | ✅ Leader elected in term 1 |
| Leader kill → failover | ✅ New leader within 2-3 terms |
| Node rejoin → sync | ✅ 41 entries synced via `/sync-log` |
| Dashboard data | ✅ All metrics, replica cards, event log populated |
| Whiteboard connection | ✅ Connected badge, leader/term shown |
| Stroke broadcast | ✅ Drawing replicated to all clients |

## How to Run

```bash
cd c:\zzz\zProj\CC
docker-compose up --build -d
```

- **Whiteboard**: http://localhost:8080
- **Dashboard**: http://localhost:8080/dashboard
- **Gateway API**: http://localhost:3000/status

![Dashboard Recording](C:/Users/hssat/.gemini/antigravity/brain/2b1ac96b-7901-4e1a-888e-f40fc0075ecc/final_verification_1776917451961.webp)
