# UBNX-developer-exercise-Dispatch-Queue
UBNX developer exercise — Dispatch Queue 


# Findings

## 1. Idempotency keyed only by `requestId`
- **Reproduce:** Enqueue `requestId: "r1"` for `workspace-a`, then enqueue `requestId: "r1"` for `workspace-b`.
- **Observed:** `workspace-b` received a copy of `workspace-a`'s row.
- **Expected:** Deduplication is scoped to `(workspaceId, requestId)`.
- **Fix:** Updated `enqueue` lookup to match both `workspaceId` and `requestId`.
- **Test:** `deduplicates by workspaceId + requestId independently across workspaces`.

## 2. Boundary condition and cancelled jobs in `processDue`
- **Reproduce:** Enqueue a job with `scheduledAt === now` and another cancelled job with `scheduledAt < now`.
- **Observed:** Exact-boundary jobs were skipped (`<`); cancelled jobs were eligible because only `sent` and `failed` were excluded.
- **Expected:** `scheduledAt <= now` and only `status === 'queued'` jobs are eligible.
- **Fix:** Changed predicate to `job.status === 'queued' && job.scheduledAt <= now`.
- **Test:** `publishes jobs due at exact now in scheduledAt then enqueue order, skipping future and cancelled`.

## 3. Global quota instead of per-workspace, per-UTC-day quota
- **Reproduce:** Enqueue jobs for `workspace-a` and `workspace-b` with `dailyLimit: 1`, plus a job for `workspace-a` on the next UTC day.
- **Observed:** Total `sent` count blocked `workspace-b` and blocked subsequent UTC days.
- **Expected:** Separate quota per `(workspaceId, UTC day)` based on `now`; failed/cancelled jobs consume no quota.
- **Fix:** Tracked `sentCounts` and `reservedCounts` keyed by `${workspaceId}:${Math.floor(now / 86400000)}`.
- **Test:** `enforces dailyLimit per workspace and UTC day, ignoring failed and cancelled jobs`.

## 4. Retry threshold, aborting loop, and stale `lastError`
- **Reproduce:** Make `publish` reject 3 times for one job while another job is queued.
- **Observed:** `processDue` threw on the first failure, skipped remaining jobs, and only marked `failed` after `attempts > 3` (4th attempt).
- **Expected:** Failed job stays `queued` up to 3 attempts, then becomes `failed`; other jobs still run; success clears `lastError`.
- **Fix:** Caught errors per job, set `failed` at `attempts >= MAX_ATTEMPTS`, tracked `attemptedInCall`, and cleared `lastError = null` on success.
- **Test:** `retries up to 3 failures, tries once per call, and does not block other jobs`.

## 5. Overlapping `processDue` races and `sending` state
- **Reproduce:** Call `processDue(now)` twice concurrently with `dailyLimit: 1`.
- **Observed:** Both calls could read the same `sent` count and double-publish or exceed `dailyLimit`; `cancel` did not observe an in-flight handoff.
- **Expected:** No duplicate in-flight publishes, quota reservations enforced across concurrent calls, `status === 'sending'` blocks `cancel`.
- **Fix:** Added `inFlightIds`, `reservedCounts`, and `status = 'sending'` around `await publish(...)`.
- **Test:** `overlapping processDue calls respect dailyLimit, prevent double publish, and block cancel while sending`.

## Tradeoffs & Uncovered Cases
- **Quota accounting on replay/historical `sentAt`:** `sentCounts` is keyed by the processing call's `now` UTC day as specified, not mutated if external state were ever restored.
- **Unbounded `jobs` array:** Matches the in-memory exercise scope without retention/eviction policies.
- **Input validation:** Only basic constructor guards were added; caller inputs are assumed well-formed per spec.

## Tooling & Verification
- Implemented and reviewed with AI assistance; verified logic line-by-line against `README.md` requirements and the test cases above. (No shell/test runner was executed in this environment, so run `npm test` after placing the files.)
