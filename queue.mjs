const MAX_ATTEMPTS = 3;
const MS_PER_DAY = 24 * 60 * 60 * 1000;

function getUtcDayKey(epochMs) {
  return Math.floor(epochMs / MS_PER_DAY);
}

function normalizeError(error) {
  return error instanceof Error ? error.message : String(error);
}

export function createQueue({ dailyLimit, publish }) {

  if (!Number.isInteger(dailyLimit) || dailyLimit <= 0) {
    throw new RangeError('dailyLimit must be a positive integer');
  }

  if (typeof publish !== 'function') {
    throw new TypeError('publish must be a function');
  }

  const jobs = [];
  const inFlightIds = new Set();
  const sentCounts = new Map(); // `${workspaceId}:${dayKey}` -> number
  const reservedCounts = new Map(); // `${workspaceId}:${dayKey}` -> number
  let nextId = 1;

  function quotaKey(workspaceId, dayKey) {
    return `${workspaceId}:${dayKey}`;
  }

  function getUsedQuota(workspaceId, dayKey) {
    const key = quotaKey(workspaceId, dayKey);
    return (sentCounts.get(key) ?? 0) + (reservedCounts.get(key) ?? 0);
  }

  function reserveQuota(workspaceId, dayKey) {
    const key = quotaKey(workspaceId, dayKey);
    reservedCounts.set(key, (reservedCounts.get(key) ?? 0) + 1);
  }
  
  function releaseQuota(workspaceId, dayKey) {
    const key = quotaKey(workspaceId, dayKey);
    const next = (reservedCounts.get(key) ?? 0) - 1;
    if (next <= 0) reservedCounts.delete(key);
    else reservedCounts.set(key, next);
  }
  
  function incrementSentQuota(workspaceId, dayKey) {
    const key = quotaKey(workspaceId, dayKey);
    sentCounts.set(key, (sentCounts.get(key) ?? 0) + 1);
  }

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobs.find(
      job => job.workspaceId === workspaceId && job.requestId === requestId,
    );
    if (existing) return { ...existing };

    const job = {
      id: String(nextId++),
      workspaceId,
      requestId,
      destination,
      scheduledAt,
      status: 'queued',
      attempts: 0,
      sentAt: null,
      lastError: null,
    };
    jobs.push(job);
    return { ...job };
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (!job || job.status !== 'queued' || inFlightIds.has(job.id)) {
      return false;
    }
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(job => ({ ...job }));
  }

  async function processDue(now) {
    const dayKey = getUtcDayKey(now);
    const attemptedInCall = new Set();

    while (true) {
      const candidates = jobs
        .filter(
          job =>
            job.status === 'queued' &&
            job.scheduledAt <= now &&
            !inFlightIds.has(job.id) &&
            !attemptedInCall.has(job.id),
        )
        .sort((a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id));

      const nextJob = candidates.find(
        job => getUsedQuota(job.workspaceId, dayKey) < dailyLimit,
      );

      if (!nextJob) break;

      attemptedInCall.add(nextJob.id);
      inFlightIds.add(nextJob.id);
      reserveQuota(nextJob.workspaceId, dayKey);
      nextJob.status = 'sending';
      nextJob.attempts += 1;

      const payload = { ...nextJob };

      try {
        await publish(payload);
        nextJob.status = 'sent';
        nextJob.sentAt = now;
        nextJob.lastError = null;
        incrementSentQuota(nextJob.workspaceId, dayKey);
      } catch (error) {
        nextJob.lastError = normalizeError(error);
        nextJob.status = nextJob.attempts >= MAX_ATTEMPTS ? 'failed' : 'queued';
      } finally {
        releaseQuota(nextJob.workspaceId, dayKey);
        inFlightIds.delete(nextJob.id);
      }
    }
  }

  return { enqueue, cancel, list, processDue };
}
