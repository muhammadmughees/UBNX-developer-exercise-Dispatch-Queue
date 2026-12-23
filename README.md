# UBNX developer exercise — Dispatch Queue

A fictional studio schedules outgoing messages for several teams. A lightweight queue sometimes behaves incorrectly around scheduling, retrying, and concurrent processing. The publisher is a mock function. All data is in memory and the runtime requires no packages, credentials or external services.

## Start

Use Node.js 22 or later. Unzip the starter, open a terminal in the folder containing package.json, and run `npm test`. The provided smoke test passes. Add focused tests using Node’s test runner, and keep the public API compatible. Automated and AI tools are allowed. Use only the fictional data here and be ready to explain the changes you submit.

## Product requirements

- The same exact `workspaceId` and `requestId` pair represents the same request, even after it is sent or cancelled. A replay returns the existing row and preserves its original destination and schedule. Two workspaces can reuse the same request ID independently.
- Times are UTC epoch milliseconds. A queued job is due at or before the supplied `now`. Jobs are considered by scheduled time, then original enqueue order. Future and cancelled jobs never reach the publisher.
- `dailyLimit` is a positive integer. Count successful publishes separately for each workspace and each UTC calendar day, using the processing call’s `now` as the sent time. Failed attempts and cancellations consume no quota. A full workspace stays queued while other workspaces continue. A new UTC day opens new capacity.
- A publisher rejection is recorded and should leave the job queued until its third failed attempt. After three failures it becomes terminally failed. A rejected job is tried at most once per processing call. Other eligible jobs can still run. On later success clear the old error. Count all publish attempts, including a successful one.
- Multiple callers can overlap `processDue` on the same queue instance. Each call must finish its own processing pass. A job can publish at most once at a time and overlapping calls must respect the same daily limit. An overlapping call for the same or later logical time may retry a previous failure after the previous call has finished.
- `cancel(id)` returns true only for a queued job that can still be cancelled. Once the queue is handing it to the publisher, cancellation returns false. `list()` returns detached snapshots in enqueue order. Job statuses you may expose are queued, sending, sent, failed and cancelled.
- Caller inputs are well-formed. Keep the implementation in memory. The exercise assumes a rejected publisher did not send the message. A real vendor timeout with an unknown delivery outcome is outside the implementation scope.

## What to send

Submit a zip of your changed files or a private source link you’ve made accessible to the reviewer. Include tests and a short `FINDINGS.md`. For each issue you addressed, describe how to reproduce it, the expected and observed behavior, your change and why the test catches the problem. Identify a case you didn’t cover or a tradeoff in your approach. Briefly mention any tools you used and how you checked their output.

Aim for 75–90 minutes. Partial work and clear reasoning are welcome. If time runs out, leave a short note about what you would tackle next. Avoid new dependencies unless you can explain why one is necessary. The walkthrough will ask you to explain or adjust one small scenario drawn from the requirements above.
