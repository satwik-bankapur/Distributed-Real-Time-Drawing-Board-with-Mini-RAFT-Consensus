#!/usr/bin/env node
// Chaos test for the MiniRAFT cluster. Requires the stack to be up:
//   docker compose up --build -d
//   node test/chaos-test.js
//
// Verifies: leader election, log replication + commit convergence,
// leader-kill failover, writes under a 2-node majority, and log
// catch-up when the killed node rejoins.

const { execSync } = require('child_process');

const REPLICAS = { replica1: 4001, replica2: 4002, replica3: 4003 };
const GATEWAY = 'http://localhost:3000';
const results = [];

const sleep = ms => new Promise(r => setTimeout(r, ms));

async function status(id) {
  try {
    const r = await fetch(`http://localhost:${REPLICAS[id]}/status`, { signal: AbortSignal.timeout(1500) });
    return await r.json();
  } catch { return null; }
}

async function waitFor(desc, fn, timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const v = await fn();
    if (v) return v;
    await sleep(500);
  }
  throw new Error(`Timed out waiting for: ${desc}`);
}

// Exactly one reachable replica (outside `down`) claims leadership.
async function findLeader(down = []) {
  const up = Object.keys(REPLICAS).filter(id => !down.includes(id));
  const statuses = (await Promise.all(up.map(status))).filter(Boolean);
  const leaders = statuses.filter(s => s.role === 'leader');
  return leaders.length === 1 ? leaders[0] : null;
}

async function postStrokes(leaderId, n) {
  const strokes = Array.from({ length: n }, (_, i) => ({
    x0: i, y0: i, x1: i + 1, y1: i + 1, color: '#000', width: 2, tool: 'draw', clientId: 'chaos-test',
  }));
  const r = await fetch(`http://localhost:${REPLICAS[leaderId]}/strokes`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ strokes }),
    signal: AbortSignal.timeout(3000),
  });
  if (r.status !== 200) throw new Error(`POST /strokes to ${leaderId} returned ${r.status}`);
}

// All reachable replicas (outside `down`) agree on log length and have committed everything.
async function converged(expectLen, down = []) {
  const up = Object.keys(REPLICAS).filter(id => !down.includes(id));
  const statuses = await Promise.all(up.map(status));
  if (statuses.some(s => !s)) return null;
  const ok = statuses.every(s => s.log_length === expectLen && s.commit_index === expectLen - 1);
  return ok ? statuses : null;
}

function compose(args) {
  execSync(`docker compose ${args}`, { cwd: `${__dirname}/..`, stdio: 'pipe' });
}

function pass(name, detail) { results.push({ name, ok: true, detail }); console.log(`  PASS  ${name} — ${detail}`); }

async function phase(name, fn) {
  console.log(`\n▶ ${name}`);
  try { await fn(); }
  catch (e) { results.push({ name, ok: false, detail: e.message }); console.log(`  FAIL  ${name} — ${e.message}`); throw e; }
}

(async () => {
  let leader, baseLen;

  await phase('Initial leader election', async () => {
    leader = await waitFor('a single leader', () => findLeader());
    pass('Initial leader election', `${leader.id} is leader in term ${leader.term}`);
  });

  await phase('Log replication (3 nodes)', async () => {
    baseLen = leader.log_length;
    await postStrokes(leader.id, 10);
    const st = await waitFor('all 3 replicas converged', () => converged(baseLen + 10));
    pass('Log replication (3 nodes)', `all replicas at log_length=${baseLen + 10}, commit_index=${st[0].commit_index}`);
  });

  const killed = leader.id;
  await phase(`Failover after killing leader (${killed})`, async () => {
    compose(`stop ${killed}`);
    const newLeader = await waitFor('new leader among survivors', () => findLeader([killed]));
    if (newLeader.id === killed) throw new Error('dead node reported as leader');
    if (newLeader.term <= leader.term) throw new Error(`term did not advance (${newLeader.term} <= ${leader.term})`);
    leader = newLeader;
    pass(`Failover after killing leader (${killed})`, `${leader.id} elected in term ${leader.term}`);
  });

  await phase('Writes with 2/3 majority', async () => {
    await postStrokes(leader.id, 10);
    await waitFor('2 survivors converged', () => converged(baseLen + 20, [killed]));
    pass('Writes with 2/3 majority', `survivors committed to log_length=${baseLen + 20} without ${killed}`);
  });

  await phase(`Rejoin + catch-up (${killed})`, async () => {
    compose(`start ${killed}`);
    await waitFor(`${killed} caught up`, () => converged(baseLen + 20), 60000);
    pass(`Rejoin + catch-up (${killed})`, `${killed} synced to log_length=${baseLen + 20}, full cluster consistent`);
  });

  await phase('Gateway leader tracking', async () => {
    const ok = await waitFor('gateway reports a leader', async () => {
      try {
        const r = await (await fetch(`${GATEWAY}/status`, { signal: AbortSignal.timeout(1500) })).json();
        return r.current_leader ? r : null;
      } catch { return null; }
    });
    pass('Gateway leader tracking', `gateway routes to ${ok.current_leader}`);
  });

  console.log(`\n${results.length}/6 checks passed. Cluster is fault-tolerant. ✔`);
})().catch(() => {
  console.error(`\n${results.filter(r => r.ok).length}/${results.length || 1} checks passed before failure. ✘`);
  console.error(`Note: the killed replica may still be stopped — run "docker compose up -d" to restore the cluster.`);
  process.exit(1);
});
