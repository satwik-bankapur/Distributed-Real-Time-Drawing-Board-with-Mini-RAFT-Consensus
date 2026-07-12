#!/usr/bin/env node
// Chaos test for the MiniRAFT cluster. Requires the stack to be up:
//   docker compose up --build -d
//   node test/chaos-test.js
//
// Drives the cluster through the full RAFT fault-tolerance story:
//   1. leader election            4. writes with a 2/3 majority
//   2. log replication            5. rejoin + catch-up
//   3. leader-kill failover       6. no commit without quorum
//   7. divergent-log truncation   8. full-cluster restart durability
//   9. gateway leader tracking
//
// Assertions are content-based (strokes tagged by phase, read back via /log),
// so they are robust to RAFT no-op entries appended on each election.
// Starts from a clean slate: run `docker compose down -v && docker compose up -d`
// first if the cluster has prior drawings.

const { execSync } = require('child_process');

const REPLICAS = { replica1: 4001, replica2: 4002, replica3: 4003 };
const GATEWAY = 'http://localhost:3000';
const ALL = Object.keys(REPLICAS);
const results = [];

const sleep = ms => new Promise(r => setTimeout(r, ms));

async function getJson(url) {
  try {
    const r = await fetch(url, { signal: AbortSignal.timeout(1500) });
    return await r.json();
  } catch { return null; }
}
const status = id => getJson(`http://localhost:${REPLICAS[id]}/status`);

// Committed visible strokes on a replica, counted by phase tag.
async function strokeCounts(id) {
  const r = await getJson(`http://localhost:${REPLICAS[id]}/log`);
  if (!r) return null;
  const counts = {};
  for (const s of r.log || []) {
    if (s && s.clientId) counts[s.clientId] = (counts[s.clientId] || 0) + 1;
  }
  return counts;
}

async function waitFor(desc, fn, timeoutMs = 45000) {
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
  const up = ALL.filter(id => !down.includes(id));
  const statuses = (await Promise.all(up.map(status))).filter(Boolean);
  const leaders = statuses.filter(s => s.role === 'leader');
  return leaders.length === 1 ? leaders[0] : null;
}

async function postStrokes(leaderId, n, tag) {
  const strokes = Array.from({ length: n }, (_, i) => ({
    x0: i, y0: i, x1: i + 1, y1: i + 1, color: '#000', width: 2, tool: 'draw',
    clientId: tag, strokeId: `${tag}-${i}`,
  }));
  const r = await fetch(`http://localhost:${REPLICAS[leaderId]}/strokes`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ strokes }),
    signal: AbortSignal.timeout(3000),
  });
  if (r.status !== 200) throw new Error(`POST /strokes to ${leaderId} returned ${r.status}`);
}

// All reachable replicas agree on log length, have committed everything,
// and hold exactly the expected strokes per phase tag.
async function converged(expectCounts, down = []) {
  const up = ALL.filter(id => !down.includes(id));
  const statuses = await Promise.all(up.map(status));
  if (statuses.some(s => !s)) return null;
  const len = statuses[0].log_length;
  if (!statuses.every(s => s.log_length === len && s.commit_index === len - 1)) return null;

  const counts = await Promise.all(up.map(strokeCounts));
  if (counts.some(c => !c)) return null;
  for (const c of counts) {
    for (const [tag, n] of Object.entries(expectCounts)) {
      if ((c[tag] || 0) !== n) return null;
    }
    for (const tag of Object.keys(c)) {
      if (!(tag in expectCounts)) return null; // unexpected strokes present
    }
  }
  return statuses;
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

const FLUSH_MS = 600; // > replica's 250ms debounced disk flush

(async () => {
  const expect = {};
  let leader;

  await phase('Initial leader election', async () => {
    leader = await waitFor('a single leader', () => findLeader());
    pass('Initial leader election', `${leader.id} is leader in term ${leader.term}`);
  });

  await phase('Log replication (3 nodes)', async () => {
    await postStrokes(leader.id, 10, 'chaos-A');
    expect['chaos-A'] = 10;
    const st = await waitFor('all 3 replicas converged on batch A', () => converged(expect));
    pass('Log replication (3 nodes)', `all replicas identical at log_length=${st[0].log_length}, fully committed`);
  });

  const killed = leader.id;
  await phase(`Failover after killing leader (${killed})`, async () => {
    compose(`stop ${killed}`);
    const newLeader = await waitFor('new leader among survivors', () => findLeader([killed]));
    if (newLeader.term <= leader.term) throw new Error(`term did not advance (${newLeader.term} <= ${leader.term})`);
    leader = newLeader;
    pass(`Failover after killing leader (${killed})`, `${leader.id} elected in term ${leader.term}`);
  });

  await phase('Writes with 2/3 majority', async () => {
    await postStrokes(leader.id, 10, 'chaos-B');
    expect['chaos-B'] = 10;
    await waitFor('2 survivors converged on batch B', () => converged(expect, [killed]));
    pass('Writes with 2/3 majority', `batch B committed by 2 nodes while ${killed} was down`);
  });

  await phase(`Rejoin + catch-up (${killed})`, async () => {
    compose(`start ${killed}`);
    await waitFor(`${killed} caught up`, () => converged(expect), 60000);
    pass(`Rejoin + catch-up (${killed})`, `${killed} synced batches A+B, full cluster consistent`);
  });

  // ── Safety: a leader without quorum accepts but must never commit ──
  const followers = ALL.filter(id => id !== leader.id);
  await phase('No commit without quorum', async () => {
    await waitFor('cluster settled before quorum loss', () => converged(expect));
    compose(`stop ${followers.join(' ')}`);
    const before = await status(leader.id);
    await postStrokes(leader.id, 5, 'chaos-uncommitted');
    await sleep(2500); // give it every chance to (wrongly) commit
    const after = await status(leader.id);
    if (after.log_length !== before.log_length + 5) throw new Error(`leader did not append (${after.log_length} vs ${before.log_length}+5)`);
    if (after.commit_index !== before.commit_index) throw new Error(`SAFETY VIOLATION: committed without quorum (commit ${before.commit_index} → ${after.commit_index})`);
    pass('No commit without quorum', `leader appended 5 entries alone but commit_index stayed at ${after.commit_index}`);
  });

  // ── Safety: deposed leader's uncommitted entries are discarded ──────
  const deposed = leader.id;
  await phase('Divergent-log truncation on rejoin', async () => {
    await sleep(FLUSH_MS);                    // let the divergent log hit disk
    compose(`stop ${deposed}`);               // dies holding 5 uncommitted entries
    compose(`start ${followers.join(' ')}`);  // majority recovers without them
    const newLeader = await waitFor('new leader among restarted majority', () => findLeader([deposed]), 60000);
    leader = newLeader;
    await postStrokes(leader.id, 5, 'chaos-D');
    expect['chaos-D'] = 5;
    await waitFor('majority converged on batch D', () => converged(expect, [deposed]));
    compose(`start ${deposed}`);
    // converged() rejects unexpected tags, so this also proves every
    // 'chaos-uncommitted' entry was truncated from the deposed leader's log.
    await waitFor(`${deposed} repaired its divergent log`, () => converged(expect), 60000);
    pass('Divergent-log truncation on rejoin', `${deposed} discarded its 5 uncommitted entries and adopted batch D`);
  });

  // ── Durability: committed drawing survives a full-cluster outage ───
  await phase('Full-cluster restart durability', async () => {
    await sleep(FLUSH_MS);
    compose(`stop ${ALL.join(' ')}`);
    compose(`start ${ALL.join(' ')}`);
    const st = await waitFor('cluster recovered with all committed strokes', () => converged(expect), 90000);
    pass('Full-cluster restart durability', `all 3 replicas recovered A=10, B=10, D=5 from disk (log_length=${st[0].log_length})`);
  });

  await phase('Gateway leader tracking', async () => {
    const ok = await waitFor('gateway reports a leader', async () => {
      const r = await getJson(`${GATEWAY}/status`);
      return r && r.current_leader ? r : null;
    });
    pass('Gateway leader tracking', `gateway routes to ${ok.current_leader}`);
  });

  console.log(`\n${results.length}/9 checks passed. Consensus, safety, and durability verified. ✔`);
})().catch(() => {
  console.error(`\n${results.filter(r => r.ok).length}/${results.length || 1} checks passed before failure. ✘`);
  console.error(`Note: some replicas may still be stopped — run "docker compose up -d" to restore the cluster.`);
  process.exit(1);
});
