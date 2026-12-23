import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

test('deduplicates by workspaceId + requestId independently across workspaces', () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const t1 = Date.UTC(2027, 0, 5, 10);
  const t2 = Date.UTC(2027, 0, 5, 12);

  const a1 = queue.enqueue({ workspaceId: 'ws-a', requestId: 'req-1', destination: 'ch-1', scheduledAt: t1 });
  const aReplay = queue.enqueue({ workspaceId: 'ws-a', requestId: 'req-1', destination: 'ch-other', scheduledAt: t2 });
  const b1 = queue.enqueue({ workspaceId: 'ws-b', requestId: 'req-1', destination: 'ch-2', scheduledAt: t1 });

  assert.equal(aReplay.id, a1.id);
  assert.equal(aReplay.destination, 'ch-1');
  assert.equal(aReplay.scheduledAt, t1);
  assert.notEqual(b1.id, a1.id);
  assert.equal(queue.list().length, 2);
});

test('publishes jobs due at exact now in scheduledAt then enqueue order, skipping future and cancelled', async () => {
  const seen = [];
  const queue = createQueue({
    dailyLimit: 10,
    publish: async job => seen.push(job.requestId),
  });

  const t = Date.UTC(2027, 0, 5, 10);
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'late-enqueue', destination: 'd', scheduledAt: t });
  const cancelled = queue.enqueue({ workspaceId: 'ws-a', requestId: 'cancel-me', destination: 'd', scheduledAt: t - 1000 });
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'early-enqueue', destination: 'd', scheduledAt: t });
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'future', destination: 'd', scheduledAt: t + 1 });

  assert.equal(queue.cancel(cancelled.id), true);
  assert.equal(queue.cancel(cancelled.id), false);

  await queue.processDue(t);
  assert.deepEqual(seen, ['late-enqueue', 'early-enqueue']);

  const rows = queue.list();
  assert.equal(rows.find(r => r.requestId === 'cancel-me').status, 'cancelled');
  assert.equal(rows.find(r => r.requestId === 'future').status, 'queued');
});

test('enforces dailyLimit per workspace and UTC day, ignoring failed and cancelled jobs', async () => {
  let failOnce = true;
  const seen = [];
  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      if (job.requestId === 'a-fail' && failOnce) {
        failOnce = false;
        throw new Error('transient');
      }
      seen.push(`${job.workspaceId}:${job.requestId}`);
    },
  });

  const day1 = Date.UTC(2027, 0, 5, 10);
  const day2 = Date.UTC(2027, 0, 6, 1);

  const cancelJob = queue.enqueue({ workspaceId: 'ws-a', requestId: 'a-cancel', destination: 'd', scheduledAt: day1 });
  queue.cancel(cancelJob.id);

  queue.enqueue({ workspaceId: 'ws-a', requestId: 'a-fail', destination: 'd', scheduledAt: day1 });
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'a-ok', destination: 'd', scheduledAt: day1 });
  queue.enqueue({ workspaceId: 'ws-b', requestId: 'b-ok', destination: 'd', scheduledAt: day1 });
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'a-day2', destination: 'd', scheduledAt: day1 });

  await queue.processDue(day1);
  // a-fail failed (consumes no quota), a-ok succeeded (uses ws-a day1 quota), b-ok succeeded (uses ws-b day1 quota)
  assert.deepEqual(seen, ['ws-a:a-ok', 'ws-b:b-ok']);

  // Next UTC day opens fresh capacity for ws-a; a-fail retries and clears lastError
  await queue.processDue(day2);
  assert.deepEqual(seen, ['ws-a:a-ok', 'ws-b:b-ok', 'ws-a:a-fail']);
  const failedThenSent = queue.list().find(r => r.requestId === 'a-fail');
  assert.equal(failedThenSent.status, 'sent');
  assert.equal(failedThenSent.attempts, 2);
  assert.equal(failedThenSent.lastError, null);
});

test('retries up to 3 failures, tries once per call, and does not block other jobs', async () => {
  const seen = [];
  const queue = createQueue({
    dailyLimit: 10,
    publish: async job => {
      seen.push(job.requestId);
      if (job.requestId === 'bad') throw new Error('boom');
    },
  });

  const t = Date.UTC(2027, 0, 5, 10);
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'bad', destination: 'd', scheduledAt: t });
  queue.enqueue({ workspaceId: 'ws-a', requestId: 'good', destination: 'd', scheduledAt: t + 1 });

  await queue.processDue(t + 10);
  await queue.processDue(t + 20);
  await queue.processDue(t + 30);

  assert.deepEqual(seen, ['bad', 'good', 'bad', 'bad']);
  const rows = queue.list();
  const bad = rows.find(r => r.requestId === 'bad');
  const good = rows.find(r => r.requestId === 'good');
  assert.equal(bad.status, 'failed');
  assert.equal(bad.attempts, 3);
  assert.equal(bad.lastError, 'boom');
  assert.equal(good.status, 'sent');
  assert.equal(good.attempts, 1);
});

test('overlapping processDue calls respect dailyLimit, prevent double publish, and block cancel while sending', async () => {
  const gates = new Map();
  const activePublishes = new Set();
  const publishedIds = [];

  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      assert.equal(activePublishes.has(job.id), false);
      assert.equal(job.status, 'sending');
      activePublishes.add(job.id);
      const gate = deferred();
      gates.set(job.id, gate);
      await gate.promise;
      activePublishes.delete(job.id);
      publishedIds.push(job.id);
    },
  });

  const t = Date.UTC(2027, 0, 5, 10);
  const j1 = queue.enqueue({ workspaceId: 'ws-a', requestId: 'r1', destination: 'd', scheduledAt: t });
  const j2 = queue.enqueue({ workspaceId: 'ws-a', requestId: 'r2', destination: 'd', scheduledAt: t });

  const p1 = queue.processDue(t);
  const p2 = queue.processDue(t);

  // Wait a microtask for j1 to enter publish
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(queue.cancel(j1.id), false);
  assert.equal(gates.size, 1);

  gates.get(j1.id).resolve();
  await Promise.all([p1, p2]);

  // Daily limit 1 across overlapping calls means only j1 published
  assert.deepEqual(publishedIds, [j1.id]);
  assert.equal(queue.list().find(r => r.id === j2.id).status, 'queued');
});

test('list returns detached snapshots in enqueue order', () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const job = queue.enqueue({
    workspaceId: 'ws-a',
    requestId: 'r1',
    destination: 'd',
    scheduledAt: Date.UTC(2027, 0, 5, 10),
  });

  const snapshot = queue.list();
  snapshot[0].status = 'cancelled';
  assert.equal(queue.list()[0].status, 'queued');
  assert.equal(snapshot[0].id, job.id);
});