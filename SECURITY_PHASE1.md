# BMA Security Patch — Phase 1

## Scope and source evidence

- Apps Script baseline: latest `main` re-read from GitHub, `955fc8b2cfa38a6ec4ec9d9012170c6dde9e6576`; local checkout matches. This happens to equal the earlier review SHA, but was independently revalidated for this patch.
- Worker baseline: latest `main` and current successful Railway deployment both `d336f86b4d534be196f32fb71cf6c8af4ca92084`.
- Worker production: deployment `11765b40-eb05-44ed-bd25-da3d7415b97a`, SUCCESS, created 2026-12-15 17:36:47 UTC, service `4148ad86-c59d-4adb-8d3a-bd0fa5cb8145`, production environment `7bdc80f9-323a-4746-aaac-1670754f9bca`, project `17796c36-2457-49b2-91c9-06feb2895f3b`. Source branch `main`; no staged changes observed. Only feature branches are being proposed.
- Apps Script deployment evidence: latest successful deployment workflow found in the complete returned run history (49 runs) is run [46225741462](https://github.com/jayapustakanusantara/bma-jastip-appsscript/actions/runs/46225741462), 2026-11-29, source `08a062508abf0388af1ca6da709e6bef23e908d6`, created and deployed version **79**. Job log confirms `Created version 79` and `Deployed *** @79`.
- This is historical deployment evidence, NOT a live read of the currently active Apps Script version. A successful source-backup run on 2026-12-15 used `955fc8b`; `clasp pull` backs up editable HEAD, not necessarily the immutable version serving `/exec`. Current immutable production version and source must be read and compared before approval to deploy. No credentials suitable for that direct read are configured in this Cloud environment; no secrets were requested/read via Railway variables or changed.
- Source recovery snapshots were made locally with `git archive` before any proposed push, retaining both baseline commit references. No production backup or data write was performed.

## Audit and changes

### Apps Script

All HTTP mutation paths are in `doPost`: Railway order enqueue, Railway delete/cancel, Railway contact-map, legacy messages.upsert order enqueue, and legacy admin SCAN (writes Script Properties). Previously only the three Railway handlers authenticated.

A shared gate now validates a nonblank configured WORKER_SECRET and a strictly matching string `payload.workerSecret` before routing, group checks, cache reads/writes, locks, queue/Sheet writes or SCAN property changes. Missing/blank configuration fails closed. Handler-specific checks remain as defense in depth. Malformed JSON returns a generic error so parser exceptions cannot echo credentials.

Legacy remains available **only with valid authentication**. Worker source proves Railway jobs use the three explicit source values; it does not prove Evolution has no additional destination. The owner explicitly selected retaining authenticated legacy because production routing is unknown. Disabling it without evidence would risk losing SCAN. Legacy clients must send the secret in the JSON body via a trusted server; never place it in query strings, customer messages or browser code. Production legacy routing remains a deployment prerequisite.

### Worker

Existing code already checked an allowlist of response bodies; HTTP 200 alone was not sufficient. Weaknesses were a shared order/delete allowlist, prefix-only contact ACK validation, authentication failures retried as technical failures (contact indefinitely), and a premature initial reaction for `QUEUED`.

The allowlists are now specific to the operation:

| Operation | Successful response body | Meaning |
| --- | --- | --- |
| Order | `ACCEPTED`, `QUEUED`, `ALREADY QUEUED` | Queue receipt/dedup only; never proof of stored ORDER |
| Delete | `CANCELLED`, `ALREADY CANCELLED`, `PROTECTED` | Existing cancellation/protection result |
| Contact map | exact `CONTACT_MAP_ACCEPTED N` with a nonnegative integer | Existing mapping batch acknowledgment, not proof every supplied mapping was accepted |

Blank/unknown bodies, HTTP 200 `ERROR`, queue busy, timeouts/network failures, HTTP 429 and 5xx remain retryable through the existing delayed order-retry mechanism. Existing order/delete limits and backoff are unchanged. HTTP 401/403, known unauthorized bodies and missing bridge configuration are permanent operational failures. Order/delete jobs move atomically into `jastip:dead`; contacts go to the existing `jastip:contact-map:dead`. They are retained for operator recovery without automatic auth retries or customer ❌ reactions. Contact transient requeue preserves the raw durable payload in a Redis transaction.

No successful initial reaction is queued from an enqueue response. The existing authenticated `/internal/order-recorded-reaction` callback remains the initial success path, invoked only after Apps Script flushes and verifies all expected Qty rows. Invalid-order ❌ and allocation 🛒/🟡/✅ rules remain unchanged. Dedup keys, order idempotency, deletion tombstones, queue names and allocation logic are unchanged.

## Verification

Local Node v24.22.3; no production endpoints were called by tests. New PR-only CI uses Node 22 and requires no package installation or secrets.

- `node --check Code.js` and `node --check index.js`: pass.
- Apps Script `node test/security-phase1.test.cjs`: **26 pass, 1 known failing TODO** (27 tests). Repeated missing/wrong/non-string secrets and empty/whitespace configuration cover all five mutation routes. Valid enqueue, duplicate after cache eviction, QUEUE BUSY, queue-write failure, full FIX/MAU BBW and Book Squad Qty/multi-item processing, idempotent retries, failed/silent ORDER writes, verification before callbacks, invalid-order ❌, pending cancellation, DAPAT protection, legacy SCAN/checkpoint/recovery, stale processing recovery and per-message LID mapping pass.
- Worker `node test/security-phase1.test.cjs`: **40 pass**. Operation-specific ACKs, bad HTTP 200 bodies, auth and HTTP status classification, network/timeout retry, durable delayed retry/release/exhaustion, auth quarantine, transient/auth contact requeue, Redis failure retention, no reaction on queue ACK/duplicate, authenticated callback dedup, 🛒/✅ group rules, allocation 🟡/✅/🛒, and deleted-message suppression pass.
- Existing Worker `node test/reaction-queue.test.js`: **6 scenarios pass**. Its harness was updated for the current blocking-client argument and Redis scheduled retry implementation; no production reaction code was changed by that adjustment.
- Sheet, HTTP and Redis clients are in-memory fakes running real application functions. Lua transitions are modeled, not executed against a real Redis server. SCAN test exercises orchestration/checkpoints and substitutes its Evolution history fetch. These checks do NOT prove live WhatsApp delivery, Apps Script hosting/auth settings, actual Redis execution, quotas or trigger installation. A separate isolated staging run is still required before claiming end-to-end coverage.

### Known existing failure; not fixed in this scope

`normalizeContactIdentity_` in baseline Code.js contains double-escaped regex literals (`/@s\\.whatsapp\\.net$/i`, `/\\D/g`, etc.). A standard `628123456789@s.whatsapp.net` is not classified as a phone, so a valid batch can return `CONTACT_MAP_ACCEPTED 0`. The regression reproduces the same failure on the untouched baseline snapshot and patched source. It is retained as an explicitly failing TODO, not counted as a passing mapping test. Existing per-message `saveContactMapping`/`getPhoneFromLid` succeeds. Do not claim that all contact mapping works or that Phase 1 is release-ready. Fixing this separate parser defect needs a separately approved scope.

## Regression risks and pre-deploy prerequisites

1. Obtain a live read of Apps Script deployment ID/version/source in the correct project and retain its exact rollback reference; historical v79 is not proof of current version. Verify that deployed source supports the verified-order callback before changing Worker behavior.
2. Confirm every real caller sends WORKER_SECRET. Existing Railway source does; unauthenticated legacy callers will intentionally stop working, including SCAN. Owner chose authenticated compatibility, not unauthenticated bypass.
3. Resolve or explicitly assess the pre-existing batch mapping defect separately, and perform the requested integration matrix with disposable Sheets, staging Redis and a test WhatsApp group. No production orders/messages may be used as a deploy test.
4. Auth/config rejects now require operator attention to dead queues. Requeue retained jobs only after diagnosis, with explicit approval for production mutations, preserving original message IDs, deletion/protection status and existing idempotency. Never blindly clear Redis or replay every job.
5. Inspect the scheduled Apps Script backup workflow before a later merge/deploy: it copies remote editable source back onto main. Coordinate the approved deployment so a backup cannot overwrite the reviewed patch. No workflow that writes production was triggered or changed here.
6. A callback failure can leave an order recorded without its initial reaction; existing recovery remains necessary. An enqueue ACK must never be promoted to a success reaction to conceal that condition.

## Proposed deployment and rollback plan — approval required

No merge, deploy, restart, secret update or production data mutation is authorized by this patch task. Both PRs are drafts until production source/routing and staging acceptance are reviewed.

After explicit deployment approval: re-read both main heads and deployment metadata, capture the actual active Apps Script version/source and current Worker deployment, validate the Apps Script project/deployment IDs, then apply only the separately approved revisions. Preserve the existing customer URL. Prefer Worker ACK/quarantine compatibility first, provided active Apps Script has the verified-order callback, then authenticated Apps Script once every active caller is compatible. Do not use a customer order or WhatsApp send as a smoke test.

If rollback is later explicitly approved: restore Worker to the verified pre-change deployment/source (currently observed `11765b40...` / `d336f86`) and point the same Apps Script deployment back to the version captured immediately before deployment. Historical v79 must NOT be used blindly. Do not alter secrets, delete queues, recreate a deployment URL, or bulk-edit orders. Retain pending/dead jobs; any reconciliation is a separate approved operation. Reverting the Apps Script gate reopens the old authentication risk, so rollback requires an incident assessment and an explicit owner decision.
