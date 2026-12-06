# Firestore Atomic-Claim + Crash-Recovery Test Harness

An executable, stdlib-only Python harness (`harness.py`, no dependencies)
that states the exact assertions for two Firestore idempotency tests,
with a durable local sink and stale fencing — so a run can be executed
and judged without any ambiguity about what "pass" means.

- **Atomic claim** — two concurrent claim attempts for one key: exactly
  one winner (HTTP 200 / `CLAIM_WON`) and one loser (HTTP 409
  `ALREADY_EXISTS` / `DUPLICATE_SUPPRESSED`). The winner's effect
  commits at the boundary (durable sink row first, then `COMMITTED`),
  and a stale-token effect write is a real attempt that must be refused
  (`FAILED_PRECONDITION`) and add zero sink rows.
- **Crash recovery** — lease expiry + takeover, reconciliation backfill,
  and torn-write durability: a truncated final sink line is discarded
  and counted, never treated as a committed effect.

## Design points

1. **Concurrent attempts.** The atomic-claim test races two transactions
   (threads + Barrier) instead of committing sequentially. Exactly one
   200 + one 409.
2. **Only 409 counts as the duplicate.** Any other non-200 (400/412/500/
   timeout) is a FAILED test, never a duplicate. The synthetic store
   distinguishes COMMITTED (idempotent replay -> duplicate) from PENDING
   (race -> conflict 409).
3. **Real effect-write in the wrong-token check.** The stale-token
   attempt carries a real sink record and must be refused AND add zero
   sink rows.
4. **COMMITTED only after the effect is durable.** `effect_write`
   appends (fsync) the sink record first, then marks the claim
   COMMITTED. A crash between the two is reconciled (backfill).
5. **No whole-database reset.** Cleanup deletes ONLY the two fixture
   claim documents (accept 200/404). The global DELETE /documents
   endpoint is never called.
6. **Sink inside the workspace.** Two separate files
   (`atomic-sink.jsonl`, `crash-sink.jsonl`) under the run workdir, and
   the workdir must resolve inside the directory containing the harness
   (`guard_workdir` refuses /tmp and any outside path).

**Open question:** whether Firestore preconditions alone can fence a
truly EXTERNAL effect (outside Firestore and outside this process).
This harness fences the local sink append with the in-process lock +
sink-before-COMMITTED ordering (synthetic) and with updateTime
preconditions + reconciliation (emulator); it does NOT claim
preconditions alone fence external effects.

## Run it

```sh
# Synthetic mode (default) — no network, no Firestore, no installs.
python3 harness.py --mode synthetic --workdir ./harness-run

# Read-only local-machine readiness report (arch, OS, 8080 listener, tool presence).
python3 harness.py --mode preflight

# Real emulator mode — ONLY with the emulator up on 127.0.0.1:8080.
# GOOGLE_CLOUD_PROJECT is supplied by the operator (any value); the
# harness only ever talks to the loopback emulator, never to real GCP.
FIRESTORE_EMULATOR_HOST=127.0.0.1:8080 \
GOOGLE_CLOUD_PROJECT=demo-project \
python3 harness.py --mode emulator --workdir ./harness-run
```

Exit codes: `0` pass · `1` an assertion failed (exact assertion printed) ·
`2` BLOCKED / fail-closed guard refused (nothing marked passed).
A correctly-refused stale-token attempt is a PASS for the test (the
refusal is the expected outcome), so the run exit is 0 when all
assertions hold.

## Exact assertions

### Baseline & fixtures (every mode, first)

- Reference rows 1–44 intact, next free row 45 — preserved verbatim.
  Both reference fingerprints are computed from a documented example
  dataset (44 rows, row i = `["demo-row-%02d" % i, "example", i]`),
  so either is reproducible: the stored fingerprint is the sha256 of
  the dataset as pretty JSON, the compact fingerprint the sha256 of its
  compact JSON.
- ATOMIC and CRASH canonical payloads hash to the fixture-file values;
  claim paths live under `demo_harness_test/idempotency/claims/{key_hash}`.
- Guard allowlist: only the reference sheet id and the demo namespace
  are allowed; production targets and live Firestore are rejected.
- Workdir guard: the run workdir must resolve inside the directory
  containing the harness; /tmp and any outside path are refused.

### Atomic claim

Two concurrent workers, one `key_hash`:

1. Exactly **1 `new_claim` (CLAIM_WON) + 1 `conflict` (HTTP 409,
   DUPLICATE_SUPPRESSED)**. Any other second-attempt status fails.
2. Winner's effect commits at the boundary: sink row lands first, then
   `COMMITTED`, `state_version == 2`.
3. Loser / stale effect write is a REAL attempt with a wrong token:
   `FAILED_PRECONDITION`, zero new sink rows.
4. Exactly **1 downstream sink row**, with `payload_sha256` equal to the
   fixture digest, `state_version == 2`, `effect_status == COMMITTED`,
   fencing stamp `[task_id; turn_id; key_hash; state_version]`, and the
   correct claim path.
5. Zero torn sink records.

Emulator mode additionally proves the real transaction: two concurrent
`:commit` calls with `currentDocument.exists == false` return exactly
one 200 and one 409; the winner's effect update is fenced by the doc's
`updateTime`; a stale `updateTime` write is refused (400/409/412) and
adds zero rows.

### Crash recovery, lease 2s

- **11A (effect landed before crash):** reclaim is an idempotent duplicate;
  reconciliation finds the existing `COMMITTED` v2 row; total rows stay 1;
  no duplicate write.
- **11A torn window (sink row landed, claim still PENDING):**
  reconciliation backfills the claim to `COMMITTED` v2 and adds no row.
- **11B (crash before effect):** after the 2s lease expires, worker-2
  takes over at `state_version == 2`; pre-write reconciliation finds
  zero rows; it writes once and commits `COMMITTED` at `state_version == 3`;
  total rows 1.
- **Stale fencing (both subcases):** worker-1's old token at
  `state_version == 1` attempts a REAL effect write: `FAILED_PRECONDITION`
  and zero new rows.
- **Durable local sink:** append-only JSONL, fsync per record. A torn
  (truncated, unterminated) final line is discarded and counted — never
  treated as a committed effect — while all committed records survive
  reopen. Asserted: exactly 1 torn record detected, 3 committed rows intact.

### Synthetic-mode isolation

- `socket`, `http.client`, `urllib.request`, and `ssl` are never imported
  in synthetic mode (asserted at the end of the run). Cost $0; production
  writes 0; live Firestore writes 0.

## Fail-closed guards (emulator mode)

- `FIRESTORE_EMULATOR_HOST` must split into exactly host `127.0.0.1` and
  port `8080` as separate literals. Any URL scheme, slash, or link-wrapped
  string is refused. `GOOGLE_CLOUD_PROJECT` must be set (any value).
  Any service-account credential env var present refuses the run. Any
  guard or transport failure → BLOCKED (exit 2), never a pass.
- REST fallback (when gRPC loopback resets): Firestore REST v1
  `:beginTransaction` / `:commit` over HTTP/1.1 on 127.0.0.1:8080, with
  `currentDocument.exists == false` for claim creation and `updateTime`
  preconditions for fencing. A refused/reset connection is BLOCKED, not a
  simulated pass.
- Cleanup is scoped: only the two fixture claim documents are deleted
  (accept 200/404). The whole-database DELETE is never used.

## Not covered by this harness

- **External trigger**: a separate event trigger is out of scope here.
- **Unattended run**: unattended execution on a separate runner is out
  of scope here. This harness does not downgrade either to design-only.

## Files

- `harness.py` — the executable harness (stdlib only).
- `README.md` — this file: assertions, runbook, guards, scope.
- `evidence-synthetic.json` — synthetic-mode evidence (PASS), produced
  by running `python3 harness.py --mode synthetic`.
- `LICENSE` — MIT.
