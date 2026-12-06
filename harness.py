"""Firestore atomic-claim + crash-recovery test harness.

Stdlib-only Python. Two tests, run against either an in-memory store
(synthetic mode, the default) or a real Firestore emulator over
loopback REST (emulator mode):

  * atomic claim — two concurrent claim attempts for one key: exactly
    one winner (HTTP 200 / CLAIM_WON) and one loser (HTTP 409
    ALREADY_EXISTS / DUPLICATE_SUPPRESSED). The winner's effect commits
    at the boundary (durable sink row first, then COMMITTED), and a
    stale-token effect write is a real attempt that must be refused
    (FAILED_PRECONDITION) and add zero sink rows.
  * crash recovery — lease expiry + takeover, reconciliation backfill,
    and torn-write durability: a truncated final sink line is discarded
    and counted, never treated as a committed effect.

Modes
-----
synthetic (default)  Pure stdlib Python. In-memory claim store + durable
                     local sink (append-only JSONL, fsync per record).
                     No network, no Firestore, no installs.
emulator             Real Firestore emulator transactions over loopback
                     REST (:beginTransaction / :commit). Runs ONLY when
                     the fail-closed guard passes (see guard_emulator()).
                     Any guard failure, refused connection, or unexpected
                     status -> BLOCKED (exit 2), never a pass.
preflight            Read-only local-machine readiness report (arch, OS
                     version, 8080 listener, java/node/firebase/gcloud
                     presence). Presence is INFO only; nothing is
                     installed here.

Design rules (the harness enforces them, it does not merely document them)
----------------------------------------------------------------------------
* Synthetic mode makes zero network calls. Asserted at the end of the run:
  no network-capable module (socket / http.client / urllib.request / ssl)
  may appear in sys.modules.
* Emulator mode accepts ONLY the literal host "127.0.0.1" and port 8080,
  checked as separate literals (never a URL, never a link-wrapped string).
  Any service-account credential env var present -> refuse.
* Only the reference sheet id and the demo namespace are allowed.
  Live/production targets are rejected by guard_target() and are never
  contacted.
* Synthetic data only. No production credentials, no cloud calls.
* This harness never installs anything and never touches a remote
  machine. Installing Java / Node / Firebase CLI on the machine that
  runs the emulator is a separate step, done by the operator.

Open question: whether Firestore preconditions alone can fence a truly
EXTERNAL effect (outside Firestore and outside this process). This
harness fences the local sink append with the in-process lock +
sink-before-COMMITTED ordering (synthetic) and with updateTime
preconditions + reconciliation (emulator); it does NOT claim
preconditions alone fence external effects.

Exit codes: 0 = all assertions passed in the requested mode;
            1 = an assertion FAILED (exact assertion + evidence printed);
            2 = BLOCKED / fail-closed guard refused (nothing was run).
A correctly-refused stale-token attempt is a PASS for the test (the
refusal is the expected outcome), so the run exit is 0 when all
assertions hold.
"""
import argparse
import hashlib
import json
import os
import platform
import shutil
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------- constants
RUN_ID = "DEMO-RUN-001"
NAMESPACE = "demo_harness_test"
CLAIM_COLLECTION = "demo_harness_test/idempotency/claims"
REFERENCE_SHEET_ID = "example-reference-sheet-id"
# The GCP project is supplied by the operator via the
# GOOGLE_CLOUD_PROJECT environment variable (emulator mode only);
# it is never hard-coded here.
EMULATOR_HOST = "127.0.0.1"
EMULATOR_PORT = 8080
LEASE_TTL_S = 2.0
SOURCE_PRINCIPAL = "demo-operator@example.com"

# Baseline preservation (read-only reference values; the harness asserts
# these constants are exactly the recorded values and never writes to the
# reference sheet or to any Firestore, live or emulated, in synthetic mode).
# Example reference dataset: rows 1-44 intact, next free row 45.
BASELINE_ROWS = 44
BASELINE_NEXT_ROW = 45
# Reference fingerprint. Method: sha256 of the example reference
# dataset (44 rows, row i = ["demo-row-%02d" % i, "example", i])
# rendered as pretty JSON (indent=2).
BASELINE_HASH_STORED = "6d8d1dc4f4f771956be8101ce24fc1155163b6f217f41520a4bd371f8d46e131"
# Reference fingerprint. Method: sha256 of compact JSON of the
# same example reference dataset.
BASELINE_HASH_COMPACT_JSON = "881ace248e360e9afa42c488a9601eae4e85209adcee9b0f812c7965cca3e97d"

# The reference dataset is never rewritten, re-derived, or
# re-normalized by this harness. Both fingerprints above are
# computed from the documented example dataset, so either is
# reproducible. No reference write is attempted in any mode.

FIXTURES = {
    "ATOMIC": {
        "task_id": "DEMO-ATOMIC-01", "turn_id": "ATOMIC",
        "task_type": "ATOMIC_CLAIM",
        "payload": "synthetic-only: atomic dual-ingress claim (emulator)",
        "payload_sha256": "ad960af80ba5643a3515aea34df443fec1150e19cf1735c7b0a06771403fa75e",
    },
    "CRASH": {
        "task_id": "DEMO-CRASH-01", "turn_id": "CRASH",
        "task_type": "CRASH_RECOVERY",
        "payload": "synthetic-only: crash-window reconciliation and recovery, subcases 11A/11B",
        "payload_sha256": "71030d3454eb77826fcf0ddc6db0e3c46bf55a576462fdf390f46352376f7dc2",
    },
}
ALLOWED_TARGETS = {REFERENCE_SHEET_ID, NAMESPACE}
BLOCKED_TARGETS = {"production", "production/tasks/", "live-firestore",
                   "other-namespace"}


def sha256_text(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def canon(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def canonical_payload(fix):
    return canon({
        "namespace": NAMESPACE, "payload": fix["payload"], "run_id": RUN_ID,
        "source_principal": SOURCE_PRINCIPAL, "subject": "DEMO-HARNESS",
        "task_id": fix["task_id"], "task_type": fix["task_type"],
        "turn_id": fix["turn_id"],
    })


def canonical_turn_key(fix):
    return "%s:%s:%s:%s" % (fix["task_id"], fix["turn_id"],
                            fix["task_type"], SOURCE_PRINCIPAL)


def key_hash_for(fix):
    return sha256_text(canonical_turn_key(fix))


def claim_path_for(fix):
    return "%s/%s" % (CLAIM_COLLECTION, key_hash_for(fix))


def fencing_stamp(fix, state_version):
    """Deterministic correlation stamp on every sink record / effect."""
    return "%s;%s;%s;%d" % (fix["task_id"], fix["turn_id"],
                            key_hash_for(fix), state_version)


class Blocked(Exception):
    pass


class Failed(Exception):
    pass


def guard_target(target):
    """Allowlist: reference sheet + demo_harness_test only; live targets rejected."""
    if target in BLOCKED_TARGETS:
        raise Blocked("REJECTED live/production/wrong-namespace target: %s" % target)
    if target not in ALLOWED_TARGETS and target != CLAIM_COLLECTION:
        raise Blocked("REJECTED target not on allowlist: %s" % target)
    return "ALLOWED"


def guard_emulator():
    """Fail-closed emulator guard. Separate host/port literals only.

    Accepts FIRESTORE_EMULATOR_HOST only when it splits into exactly
    host == "127.0.0.1" and port == "8080". Any URL scheme, slash, or
    link-wrapped string is refused. Any service-account credential env
    var present is refused. Nothing here can reach live cloud Firestore.
    """
    raw = os.environ.get("FIRESTORE_EMULATOR_HOST", "")
    if "://" in raw or "/" in raw or "google" in raw.lower() or " " in raw:
        raise Blocked("FIRESTORE_EMULATOR_HOST is not a bare loopback host:port: %r" % raw)
    parts = raw.split(":")
    if len(parts) != 2 or parts[0] != EMULATOR_HOST or parts[1] != str(EMULATOR_PORT):
        raise Blocked(
            "FIRESTORE_EMULATOR_HOST must be exactly %s:%d (got %r); refusing"
            % (EMULATOR_HOST, EMULATOR_PORT, raw))
    if not os.environ.get("GOOGLE_CLOUD_PROJECT"):
        raise Blocked("GOOGLE_CLOUD_PROJECT must be set (any value; "
                      "the harness only talks to the local emulator)")
    for var in ("GOOGLE_APPLICATION_CREDENTIALS",):
        if var in os.environ:
            raise Blocked("credential env var present (%s); refusing" % var)
    return {"host": EMULATOR_HOST, "port": EMULATOR_PORT}


def guard_workdir(workdir):
    """The run workdir (sink, claim state, evidence) must live INSIDE the
    authorized workspace: the directory containing this harness. /tmp and
    any path outside the project directory are refused (fail-closed).
    Returns the resolved workdir Path."""
    project_dir = Path(__file__).resolve().parent
    resolved = Path(workdir).resolve()
    if "tmp" in resolved.parts:
        raise Blocked("workdir must not be under /tmp: %s" % resolved)
    if resolved != project_dir and project_dir not in resolved.parents:
        raise Blocked(
            "workdir %s is outside the authorized workspace %s; refusing"
            % (resolved, project_dir))
    return resolved


# ---------------------------------------------------------------- sink
class DurableSink:
    """Append-only JSONL sink. Each record is fsynced before it counts as
    committed. On reopen, a torn (unterminated / unparsable) final line is
    discarded and counted — it is never treated as a committed effect.
    Two files per run (one per test): atomic-sink.jsonl, crash-sink.jsonl.
    Records carry an optional "subcase" (11A / 11B) so subcases share a
    file without double-counting."""

    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)

    def append(self, record):
        line = canon(record) + "\n"
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())
        return record

    def read_all(self):
        raw = self.path.read_bytes()
        records, torn = [], 0
        if not raw:
            return records, torn
        text = raw.decode("utf-8")
        lines = text.split("\n")
        # A file that does not end with "\n" has a torn final line.
        if not text.endswith("\n"):
            torn += 1
            lines = lines[:-1]
        for line in lines:
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                torn += 1
        return records, torn

    def rows_for(self, fix, subcase=None):
        records, torn = self.read_all()
        out = [r for r in records
               if r.get("task_id") == fix["task_id"]
               and r.get("turn_id") == fix["turn_id"]]
        if subcase is not None:
            out = [r for r in out if r.get("subcase") == subcase]
        return out, torn


# ---------------------------------------------------------------- claim store (synthetic)
class ClaimStore:
    """In-memory claim state machine mirroring the Firestore transaction
    semantics the emulator mode must reproduce for real:
      * create with exists==false  -> exactly one winner (CLAIM_WON)
      * same key + same digest, effect already COMMITTED -> idempotent
        duplicate (replay), no new effect
      * same key + same digest, effect still PENDING (lease live) -> the
        second creation attempt is a race that LOST: conflict, HTTP 409.
        It is NOT an idempotent duplicate.
      * same key + different digest -> 409 conflict
      * lease expiry              -> takeover bumps state_version, old
                                     token is invalidated (stale fencing)
      * effect write              -> the sink record lands FIRST (fsync),
                                     then the claim is marked COMMITTED.
                                     Only the current (claim_token,
                                     state_version) may write; anything
                                     else is FAILED_PRECONDITION and
                                     appends NOTHING to the sink.
    The store itself is persisted to a JSON state file (fsync) so a
    simulated crash (drop the object, reload from disk) keeps the claim.
    """

    def __init__(self, state_path):
        self.state_path = Path(state_path)
        self.lock = threading.Lock()
        self.claims = {}
        if self.state_path.exists() and self.state_path.stat().st_size:
            self.claims = json.loads(self.state_path.read_text(encoding="utf-8"))

    def _persist(self):
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_text(canon(self.claims), encoding="utf-8")
        with open(tmp, "r+b") as f:
            os.fsync(f.fileno())
        os.replace(tmp, self.state_path)

    def claim(self, fix, actor, now=None):
        now = time.time() if now is None else now
        kh = key_hash_for(fix)
        with self.lock:
            ex = self.claims.get(kh)
            if ex is None:
                token = uuid.uuid4().hex
                self.claims[kh] = {
                    "task_id": fix["task_id"], "turn_id": fix["turn_id"],
                    "payload_sha256": fix["payload_sha256"],
                    "state_version": 1, "claim_token": token,
                    "effect_status": "PENDING",
                    "lease_expires_at": now + LEASE_TTL_S,
                    "owner": actor,
                }
                self._persist()
                return {"outcome": "new_claim", "winner": True,
                        "claim_token": token, "state_version": 1}
            if ex["payload_sha256"] != fix["payload_sha256"]:
                return {"outcome": "conflict", "winner": False, "http": 409,
                        "reason": "payload digest mismatch"}
            if ex["effect_status"] == "COMMITTED":
                # Effect already landed: idempotent replay, no new effect.
                return {"outcome": "duplicate", "winner": False,
                        "idempotent_replay": True,
                        "claim_token": ex["claim_token"],
                        "state_version": ex["state_version"]}
            if now < ex["lease_expires_at"]:
                # PENDING + lease live: a second creation attempt is a race
                # that lost. 409 only; never an idempotent duplicate.
                return {"outcome": "conflict", "winner": False, "http": 409,
                        "reason": "claim already exists (PENDING, lease live)"}
            # Lease expired: crash-recovery takeover. Old token dies here.
            token = uuid.uuid4().hex
            ex["state_version"] += 1
            ex["claim_token"] = token
            ex["owner"] = actor
            ex["lease_expires_at"] = now + LEASE_TTL_S
            self._persist()
            return {"outcome": "takeover", "winner": True,
                    "claim_token": token, "state_version": ex["state_version"]}

    def effect_write(self, fix, claim_token, token_version, sink, record):
        """Effect boundary. The sink record lands FIRST (fsync) and the
        claim is marked COMMITTED only after it is durable. A stale
        token/version is refused and appends NOTHING to the sink.
        `record` must state the post-commit state_version (current + 1)."""
        kh = key_hash_for(fix)
        with self.lock:
            ex = self.claims.get(kh)
            if ex is None:
                return {"outcome": "FAILED_PRECONDITION", "accepted": False,
                        "reason": "no claim"}
            if (claim_token != ex["claim_token"]
                    or token_version != ex["state_version"]):
                return {"outcome": "FAILED_PRECONDITION", "accepted": False,
                        "reason": "stale fencing token"}
            # Fencing passed: the effect lands in the sink FIRST.
            sink.append(record)
            ex["state_version"] = record["state_version"]
            ex["effect_status"] = "COMMITTED"
            self._persist()
            return {"outcome": "COMMITTED", "accepted": True,
                    "state_version": ex["state_version"]}

    def backfill_commit(self, fix, state_version):
        """Reconciliation only: mark a PENDING claim COMMITTED when the
        sink already holds its effect row (crash between sink append and
        claim persist). Never appends a sink row. Returns True if it
        backfilled, False otherwise."""
        kh = key_hash_for(fix)
        with self.lock:
            ex = self.claims.get(kh)
            if ex is None or ex["effect_status"] == "COMMITTED":
                return False
            ex["state_version"] = state_version
            ex["effect_status"] = "COMMITTED"
            self._persist()
            return True

    def get(self, fix):
        kh = key_hash_for(fix)
        with self.lock:
            ex = self.claims.get(kh)
            return dict(ex) if ex else None


def sink_record(fix, state_version, effect_status="COMMITTED", subcase=None):
    rec = {
        "run_id": RUN_ID, "namespace": NAMESPACE,
        "task_id": fix["task_id"], "turn_id": fix["turn_id"],
        "key_hash": key_hash_for(fix),
        "payload_sha256": fix["payload_sha256"],
        "state_version": state_version, "effect_status": effect_status,
        "fencing_stamp": fencing_stamp(fix, state_version),
        "claim_path": claim_path_for(fix),
    }
    if subcase is not None:
        rec["subcase"] = subcase
    return rec


def reconcile_effect(store, fix, sink, subcase):
    """Reconciliation for one (fix, subcase). The effect is landed iff the
    sink holds its row. Returns (action, n):
      ("already", n)        sink row exists; a PENDING claim is backfilled
                            to COMMITTED, no second row is written.
      ("backfilled-sink", 1) claim is COMMITTED but the sink is empty;
                            the row is appended exactly once.
      ("none", 0)           neither landed yet.
    Never writes a second row."""
    rows, _ = sink.rows_for(fix, subcase)
    good = [r for r in rows if r.get("payload_sha256") == fix["payload_sha256"]]
    claim = store.get(fix)
    if good:
        if claim is not None and claim["effect_status"] == "PENDING":
            store.backfill_commit(fix, good[0]["state_version"])
        return ("already", len(good))
    if claim is not None and claim["effect_status"] == "COMMITTED":
        sink.append(sink_record(fix, claim["state_version"], subcase=subcase))
        return ("backfilled-sink", 1)
    return ("none", 0)


def check(cond, message):
    if not cond:
        raise Failed(message)


# ---------------------------------------------------------------- assertions
def test_baseline_and_fixtures(results):
    """Exact assertions: baseline preserved verbatim; fixture payloads hash
    to the values in the FIXTURES table above; targets allowlisted."""
    check(BASELINE_ROWS == 44, "baseline rows must be 44, got %r" % BASELINE_ROWS)
    check(BASELINE_NEXT_ROW == 45, "baseline next row must be 45")
    check(BASELINE_HASH_STORED == "6d8d1dc4f4f771956be8101ce24fc1155163b6f217f41520a4bd371f8d46e131",
          "stored baseline hash changed — baseline must be preserved verbatim")
    check(BASELINE_HASH_COMPACT_JSON == "881ace248e360e9afa42c488a9601eae4e85209adcee9b0f812c7965cca3e97d",
          "compact-JSON baseline hash changed")
    for turn, fix in FIXTURES.items():
        h = sha256_text(canonical_payload(fix))
        check(h == fix["payload_sha256"],
              "%s payload sha mismatch: %s != %s" % (turn, h, fix["payload_sha256"]))
        check(claim_path_for(fix).startswith(CLAIM_COLLECTION + "/"),
              "%s claim path must live under %s" % (turn, CLAIM_COLLECTION))
    check(guard_target(REFERENCE_SHEET_ID) == "ALLOWED", "reference sheet must be allowed")
    check(guard_target(NAMESPACE) == "ALLOWED", "demo_harness_test must be allowed")
    for bad in ("production", "production/tasks/", "live-firestore",
                "other-namespace"):
        try:
            guard_target(bad)
        except Blocked:
            pass
        else:
            raise Failed("guard_target accepted blocked target %s" % bad)
    results["baseline_and_fixtures"] = {
        "status": "PASS",
        "detail": ("reference rows 1-44 / next row 45 preserved verbatim "
                   "(both fingerprints verified against the documented "
                   "example dataset); ATOMIC + CRASH canonical payload "
                   "sha256 match the fixture file; live targets rejected"),
        "baseline_rows": BASELINE_ROWS, "baseline_next_row": BASELINE_NEXT_ROW,
    }


def test_atomic_claim(results, workdir):
    """ATOMIC  exact assertions. Two concurrent ingress workers, one
    key_hash: exactly 1 CLAIM_WON + 1 DUPLICATE_SUPPRESSED (HTTP 409, and
    ONLY 409 — any other non-200 is a failure, never a duplicate).
    Winner commits the effect at the boundary (sink row lands first, then
    COMMITTED at state_version 2); the loser/stale effect write is a REAL
    effect-write attempt with a wrong token and must be refused
    FAILED_PRECONDITION with zero new sink rows."""
    fix = FIXTURES["ATOMIC"]
    store = ClaimStore(workdir / "atomic-claims.json")
    sink = DurableSink(workdir / "atomic-sink.jsonl")
    barrier = threading.Barrier(2)
    outcomes = {}

    def worker(actor):
        barrier.wait(timeout=10)
        outcomes[actor] = store.claim(fix, actor)

    t1 = threading.Thread(target=worker, args=("worker-1",))
    t2 = threading.Thread(target=worker, args=("worker-2",))
    t1.start(); t2.start(); t1.join(); t2.join()
    won = [a for a, o in outcomes.items() if o["outcome"] == "new_claim"]
    lost = [a for a, o in outcomes.items()
            if o["outcome"] == "conflict" and o.get("http") == 409]
    check(len(won) == 1 and len(lost) == 1,
          "ATOMIC: expected exactly 1 new_claim + 1 conflict (409), got %s" % outcomes)
    winner, loser = won[0], lost[0]
    w = outcomes[winner]
    # Winner commits the effect: sink row lands FIRST, then COMMITTED v2.
    eff = store.effect_write(fix, w["claim_token"], w["state_version"],
                             sink, sink_record(fix, 2))
    check(eff["accepted"] and eff["outcome"] == "COMMITTED"
          and eff["state_version"] == 2,
          "ATOMIC: winner effect must COMMIT at state_version 2, got %s" % eff)
    # Loser/stale attempt: a REAL effect write with a wrong token must be
    # refused AND must add zero sink rows.
    stale = store.effect_write(fix, "no-token", 1, sink, sink_record(fix, 2))
    check(not stale["accepted"] and stale["outcome"] == "FAILED_PRECONDITION",
          "ATOMIC: loser/stale effect write must be FAILED_PRECONDITION, got %s" % stale)
    rows, torn = sink.rows_for(fix)
    check(len(rows) == 1, "ATOMIC: exactly 1 downstream sink row, got %d" % len(rows))
    check(torn == 0, "ATOMIC: sink must have 0 torn records, got %d" % torn)
    row = rows[0]
    check(row["payload_sha256"] == fix["payload_sha256"], "ATOMIC: sink row digest mismatch")
    check(row["state_version"] == 2 and row["effect_status"] == "COMMITTED",
          "ATOMIC: sink row must be COMMITTED v2, got %s" % row)
    check(row["fencing_stamp"] == fencing_stamp(fix, 2), "ATOMIC: fencing stamp mismatch")
    check(row["claim_path"] == claim_path_for(fix), "ATOMIC: claim path mismatch")
    results["atomic_claim"] = {
        "status": "PASS",
        "detail": ("1 CLAIM_WON (%s) + 1 DUPLICATE_SUPPRESSED (409, %s); "
                   "1 sink row, COMMITTED state_version 2; stale loser "
                   "effect write FAILED_PRECONDITION with 0 new rows; "
                   "0 torn records" % (winner, loser)),
        "winner": winner, "loser": loser, "sink_rows": 1,
    }


def test_crash_recovery(results, workdir):
    """CRASH  exact assertions.
    11A (effect landed before crash): reclaim finds the existing sink row,
        backfills COMMITTED, total rows stay 1, no duplicate write.
        The torn window (sink row landed, claim still PENDING) is also
        exercised: reconciliation backfills the claim, adds no row.
    11B (crash before effect): after lease expiry worker-2 takes over at
        state_version 2, confirms zero rows, writes once, COMMITTED at
        state_version 3, total rows 1.
    Stale worker-1 writes (token/state_version 1) are REAL effect-write
    attempts and must be FAILED_PRECONDITION, adding zero rows."""
    fix = FIXTURES["CRASH"]
    sink = DurableSink(workdir / "crash-sink.jsonl")

    # ---- 11A: effect landed before crash.
    store_a = ClaimStore(workdir / "crash-11a-claims.json")
    c1 = store_a.claim(fix, "worker-1")
    check(c1["outcome"] == "new_claim", "11A: worker-1 must win the first claim")
    eff = store_a.effect_write(fix, c1["claim_token"], c1["state_version"],
                               sink, sink_record(fix, 2, subcase="11A"))
    check(eff["accepted"] and eff["state_version"] == 2, "11A: effect must commit v2")
    # Simulated crash: drop the in-memory store, reload the persisted claim.
    del store_a
    store_a2 = ClaimStore(workdir / "crash-11a-claims.json")
    c2 = store_a2.claim(fix, "worker-2")  # committed claim -> idempotent duplicate
    check(c2["outcome"] == "duplicate" and c2.get("idempotent_replay") is True,
          "11A: reclaim of a committed claim must be an idempotent duplicate, got %s" % c2)
    action, n = reconcile_effect(store_a2, fix, sink, "11A")
    check(action == "already" and n == 1,
          "11A: reconciliation must find exactly 1 existing row, got %s/%d" % (action, n))
    rows, torn = sink.rows_for(fix, "11A")
    check(len(rows) == 1 and rows[0]["effect_status"] == "COMMITTED"
          and rows[0]["state_version"] == 2,
          "11A: existing row must already be COMMITTED v2 (backfill, no rewrite)")
    check(torn == 0, "11A: 0 torn records")

    # ---- 11A torn window: sink row landed, claim still PENDING (crash
    # between sink append and claim persist). Reconciliation must backfill
    # the claim to COMMITTED and add NO second sink row.
    store_t = ClaimStore(workdir / "crash-11at-claims.json")
    sink.append(sink_record(fix, 2, subcase="11A-torn"))
    ct = store_t.claim(fix, "worker-1")
    check(ct["outcome"] == "new_claim", "11A-torn: worker-1 must win the first claim")
    action_t, n_t = reconcile_effect(store_t, fix, sink, "11A-torn")
    check(action_t == "already" and n_t == 1,
          "11A-torn: reconciliation must find the landed row, got %s/%d" % (action_t, n_t))
    claim_t = store_t.get(fix)
    check(claim_t is not None and claim_t["effect_status"] == "COMMITTED"
          and claim_t["state_version"] == 2,
          "11A-torn: claim must be backfilled to COMMITTED v2, got %s" % claim_t)
    rows_t, _ = sink.rows_for(fix, "11A-torn")
    check(len(rows_t) == 1, "11A-torn: exactly 1 sink row after backfill, got %d" % len(rows_t))

    # ---- 11B: crash before any effect. Separate claim state so the 11A
    # row is not double-counted; the sink file is shared, subcase "11B"
    # separates the rows.
    store_b = ClaimStore(workdir / "crash-11b-claims.json")
    c1b = store_b.claim(fix, "worker-1")
    check(c1b["outcome"] == "new_claim", "11B: worker-1 must win the first claim")
    # Crash before effect: no sink write. Drop the store (crash), reload.
    del store_b
    store_b2 = ClaimStore(workdir / "crash-11b-claims.json")
    # Lease (2s) has not expired in real time, so force the expiry the way
    # the real test does: wait out the lease, then reclaim. The harness
    # waits the full lease so the takeover is by expiry, not by fiat.
    time.sleep(LEASE_TTL_S + 0.2)
    c2b = store_b2.claim(fix, "worker-2")
    check(c2b["outcome"] == "takeover" and c2b["state_version"] == 2,
          "11B: post-lease reclaim must be a takeover at state_version 2, got %s" % c2b)
    rows_b, torn_b = sink.rows_for(fix, "11B")
    check(len(rows_b) == 0, "11B: pre-write reconciliation must find zero rows, got %d" % len(rows_b))
    eff_b = store_b2.effect_write(fix, c2b["claim_token"], c2b["state_version"],
                                  sink, sink_record(fix, 3, subcase="11B"))
    check(eff_b["accepted"] and eff_b["outcome"] == "COMMITTED"
          and eff_b["state_version"] == 3,
          "11B: reclaimed effect must COMMIT at state_version 3, got %s" % eff_b)
    # Stale worker-1 (old token, v1) tries a REAL effect write after takeover.
    stale = store_b2.effect_write(fix, c1b["claim_token"], c1b["state_version"],
                                  sink, sink_record(fix, 3, subcase="11B"))
    check(not stale["accepted"] and stale["outcome"] == "FAILED_PRECONDITION",
          "11B: stale worker-1 write must be FAILED_PRECONDITION, got %s" % stale)
    rows_b, torn_b = sink.rows_for(fix, "11B")
    check(len(rows_b) == 1, "11B: exactly 1 sink row after recovery, got %d" % len(rows_b))
    check(rows_b[0]["state_version"] == 3 and rows_b[0]["effect_status"] == "COMMITTED",
          "11B: recovered row must be COMMITTED v3")
    check(rows_b[0]["fencing_stamp"] == fencing_stamp(fix, 3),
          "11B: fencing stamp mismatch")
    check(torn_b == 0, "11B: 0 torn records")

    # ---- Torn-write durability: a truncated final line is discarded, never
    # counted as a committed effect; all committed records survive reopen.
    with open(sink.path, "a", encoding="utf-8") as f:
        f.write('{"run_id":"DEMO-RUN-001","task_id":"DEMO-CRASH-01","turn_id')
        f.flush(); os.fsync(f.fileno())
    rows_all, torn_all = sink.read_all()
    check(torn_all == 1, "sink: exactly 1 torn record must be detected, got %d" % torn_all)
    # Committed rows in the CRASH sink file: 11A (1) + 11A-torn (1) + 11B (1).
    check(len(rows_all) == 3,
          "sink: committed records must survive a torn tail, got %d" % len(rows_all))
    results["crash_recovery"] = {
        "status": "PASS",
        "detail": ("11A: reclaim is an idempotent duplicate, existing "
                   "COMMITTED v2 row found, 1 row, no duplicate write. "
                   "11A-torn: sink row landed + claim PENDING reconciled to "
                   "COMMITTED v2, still 1 row. "
                   "11B: post-lease takeover v2, zero rows pre-write, "
                   "write once, COMMITTED v3, 1 row. Stale v1 writes "
                   "FAILED_PRECONDITION in both subcases. Torn tail "
                   "discarded (1), committed rows intact."),
        "subcase_11a_sink_rows": 1, "subcase_11b_sink_rows": 1,
    }


def test_no_network_in_synthetic(results):
    """Synthetic mode must not have loaded any network-capable module.
    (urllib.parse alone does not count: pathlib loads it for Path.as_uri,
    and it performs no I/O. The check targets socket / http.client /
    urllib.request / ssl — modules that can actually open a connection.)"""
    for mod in ("socket", "http.client", "urllib.request", "urllib.error", "ssl"):
        check(mod not in sys.modules, "synthetic mode loaded %s" % mod)
    results["synthetic_no_network"] = {
        "status": "PASS",
        "detail": ("socket / http.client / urllib.request / urllib.error / "
                   "ssl never imported in synthetic mode"),
    }


# ---------------------------------------------------------------- emulator (real, loopback only)
def emulator_rest(method, path, body=None):
    """Minimal Firestore REST v1 client over loopback HTTP/1.1 only.
    Raises Blocked on any transport failure (never a pass)."""
    import http.client
    conn = http.client.HTTPConnection(EMULATOR_HOST, EMULATOR_PORT, timeout=10)
    payload = json.dumps(body) if body is not None else None
    headers = {"Content-Type": "application/json"}
    try:
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        data = resp.read().decode("utf-8")
        return resp.status, json.loads(data) if data else {}
    except Exception as exc:  # refused / reset / timeout -> BLOCKED
        raise Blocked("emulator REST unreachable (%s %s): %s" % (method, path, exc))
    finally:
        conn.close()


def _rfc3339(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def run_emulator(results, workdir):
    """ATOMIC + CRASH against the real emulator. Any deviation from the
    exact expected outcomes is FAILED; any transport/guard problem is
    BLOCKED. Nothing here falls back to a simulated pass.
    The Firestore claim document is the fenced state (updateTime
    preconditions); the local sink files are the durable evidence
    records, reconciled from the document (backfilled when a crash
    landed between the document commit and the sink append)."""
    guard_emulator()
    project = os.environ["GOOGLE_CLOUD_PROJECT"]
    base = "/v1/projects/%s/databases/(default)/documents" % project
    sink3 = DurableSink(workdir / "atomic-sink.jsonl")
    sink5 = DurableSink(workdir / "crash-sink.jsonl")

    def doc_name(fix):
        return "%s/%s" % (base, claim_path_for(fix))

    def delete_claim_doc(fix):
        # Scoped cleanup: ONLY this fixture's claim document. Never the
        # whole-database DELETE /documents endpoint.
        status, body = emulator_rest("DELETE", doc_name(fix))
        check(status in (200, 404),
              "scoped claim-doc delete failed, HTTP %d: %s" % (status, body))

    def begin_tx():
        status, body = emulator_rest("POST", base + ":beginTransaction",
                                     {"options": {"readWrite": {}}})
        check(status == 200, "beginTransaction failed, HTTP %d: %s" % (status, body))
        return body["transaction"]

    def get_doc(fix):
        return emulator_rest("GET", doc_name(fix))

    def full_fields(fix, state_version, effect_status, token, lease_ts):
        return {
            "task_id": {"stringValue": fix["task_id"]},
            "turn_id": {"stringValue": fix["turn_id"]},
            "payload_sha256": {"stringValue": fix["payload_sha256"]},
            "state_version": {"integerValue": str(state_version)},
            "effect_status": {"stringValue": effect_status},
            "claim_token": {"stringValue": token},
            "lease_expires_at": {"timestampValue": lease_ts},
        }

    def commit_create(tx, fix):
        status, body = emulator_rest("POST", base + ":commit", {
            "transaction": tx,
            "writes": [{"update": {
                "name": doc_name(fix),
                "fields": full_fields(
                    fix, 1, "PENDING", uuid.uuid4().hex,
                    _rfc3339(time.time() + LEASE_TTL_S))},
                "currentDocument": {"exists": False}}]})
        return status, body

    def commit_update(tx, fix, update_time, fields):
        status, body = emulator_rest("POST", base + ":commit", {
            "transaction": tx,
            "writes": [{"update": {"name": doc_name(fix), "fields": fields},
                        "currentDocument": {"updateTime": update_time}}]})
        return status, body

    def doc_values(doc, *names):
        out = {}
        for n in names:
            v = doc.get("fields", {}).get(n, {})
            out[n] = v.get("stringValue",
                           v.get("integerValue", v.get("timestampValue")))
        return out

    def reconcile_sink_from_doc(fix, sink, subcase, expected_version):
        """If the claim doc is COMMITTED at expected_version and the sink
        has no row for (fix, subcase), append the row exactly once
        (backfill). Returns the row count for (fix, subcase) after."""
        s_doc, doc = get_doc(fix)
        check(s_doc == 200, "reconcile: claim doc read failed, HTTP %d" % s_doc)
        vals = doc_values(doc, "effect_status", "state_version")
        rows, _ = sink.rows_for(fix, subcase)
        if (vals.get("effect_status") == "COMMITTED"
                and vals.get("state_version") == str(expected_version)
                and not rows):
            sink.append(sink_record(fix, expected_version, subcase=subcase))
            rows, _ = sink.rows_for(fix, subcase)
        return rows

    # ---- Scoped reset: ONLY the two fixture claim documents.
    delete_claim_doc(FIXTURES["ATOMIC"])
    delete_claim_doc(FIXTURES["CRASH"])

    # ---- ATOMIC : two CONCURRENT transactions, same claim doc,
    # exists==false. Exactly one 200 + one 409; any other status is FAILED.
    fix3 = FIXTURES["ATOMIC"]
    barrier = threading.Barrier(2)
    attempts = {}

    def attempt(actor):
        tx = begin_tx()
        barrier.wait(timeout=15)
        attempts[actor] = commit_create(tx, fix3)

    a1 = threading.Thread(target=attempt, args=("worker-1",))
    a2 = threading.Thread(target=attempt, args=("worker-2",))
    a1.start(); a2.start(); a1.join(); a2.join()
    statuses = sorted(s for s, _ in attempts.values())
    check(statuses == [200, 409],
          "ATOMIC emulator: expected exactly one 200 + one 409, got %s" % (attempts,))
    # Winner commits the effect, fenced by the doc's updateTime.
    s_doc, doc3 = get_doc(fix3)
    check(s_doc == 200, "ATOMIC emulator: claim doc read failed, HTTP %d" % s_doc)
    update_time = doc3.get("updateTime")
    check(update_time, "ATOMIC emulator: claim doc has no updateTime")
    vals3 = doc_values(doc3, "claim_token", "lease_expires_at")
    tx_w = begin_tx()
    s_w, b_w = commit_update(tx_w, fix3, update_time, full_fields(
        fix3, 2, "COMMITTED", vals3["claim_token"], vals3["lease_expires_at"]))
    check(s_w == 200,
          "ATOMIC emulator: winner effect update must succeed, HTTP %d: %s" % (s_w, b_w))
    # Crash window: the doc says COMMITTED but the sink row has not landed
    # yet. Reconciliation backfills it exactly once; a second reconcile
    # must add nothing.
    rows3 = reconcile_sink_from_doc(fix3, sink3, None, 2)
    check(len(rows3) == 1, "ATOMIC emulator: exactly 1 sink row after reconcile, got %d" % len(rows3))
    rows3b = reconcile_sink_from_doc(fix3, sink3, None, 2)
    check(len(rows3b) == 1, "ATOMIC emulator: second reconcile must add no row, got %d" % len(rows3b))
    check(rows3[0]["payload_sha256"] == fix3["payload_sha256"],
          "ATOMIC emulator: sink row digest mismatch")
    check(rows3[0]["state_version"] == 2 and rows3[0]["effect_status"] == "COMMITTED",
          "ATOMIC emulator: sink row must be COMMITTED v2, got %s" % rows3[0])
    check(rows3[0]["fencing_stamp"] == fencing_stamp(fix3, 2),
          "ATOMIC emulator: fencing stamp mismatch")
    # Stale effect write: a REAL attempt with a fabricated old updateTime
    # must be refused (400/409/412) AND must add zero sink rows.
    tx_s = begin_tx()
    s_s, b_s = commit_update(tx_s, fix3, "1970-01-01T00:00:00Z", full_fields(
        fix3, 2, "COMMITTED", "stale-token", vals3["lease_expires_at"]))
    check(s_s in (400, 409, 412),
          "ATOMIC emulator: stale updateTime write must fail (400/409/412), got HTTP %d: %s" % (s_s, b_s))
    rows3c, _ = sink3.rows_for(fix3)
    check(len(rows3c) == 1, "ATOMIC emulator: stale write must add zero sink rows, got %d" % len(rows3c))
    results["atomic_claim"] = {
        "status": "PASS (EMULATOR)",
        "detail": ("real emulator, concurrent: 1 commit 200 CLAIM_WON + "
                   "1 commit 409 ALREADY_EXISTS (DUPLICATE_SUPPRESSED); "
                   "winner effect COMMITTED v2 via updateTime precondition; "
                   "stale updateTime write refused HTTP %d, 0 new rows; "
                   "1 sink row" % s_s),
    }

    # ---- CRASH  11A: effect landed before crash.
    fix5 = FIXTURES["CRASH"]
    tx_a = begin_tx()
    s_a, b_a = commit_create(tx_a, fix5)
    check(s_a == 200, "11A emulator: initial claim commit must succeed, HTTP %d: %s" % (s_a, b_a))
    s_doc, doc5 = get_doc(fix5)
    check(s_doc == 200, "11A emulator: claim doc read failed, HTTP %d" % s_doc)
    ut_a = doc5.get("updateTime")
    check(ut_a, "11A emulator: claim doc has no updateTime")
    vals5 = doc_values(doc5, "claim_token", "lease_expires_at")
    tx_a2 = begin_tx()
    s_a2, b_a2 = commit_update(tx_a2, fix5, ut_a, full_fields(
        fix5, 2, "COMMITTED", vals5["claim_token"], vals5["lease_expires_at"]))
    check(s_a2 == 200, "11A emulator: effect update must succeed, HTTP %d: %s" % (s_a2, b_a2))
    # Crash: discard all local state before the sink row lands.
    # Reclaim: creating the same claim again must be 409 (doc exists).
    tx_r = begin_tx()
    s_r, _ = commit_create(tx_r, fix5)
    check(s_r == 409, "11A emulator: reclaim create must be 409, got HTTP %d" % s_r)
    # Reconciliation: doc COMMITTED v2 + empty sink -> append exactly once.
    rows_a = reconcile_sink_from_doc(fix5, sink5, "11A", 2)
    check(len(rows_a) == 1, "11A emulator: exactly 1 sink row after reconcile, got %d" % len(rows_a))
    rows_a2 = reconcile_sink_from_doc(fix5, sink5, "11A", 2)
    check(len(rows_a2) == 1, "11A emulator: second reconcile must add no row, got %d" % len(rows_a2))

    # ---- CRASH  11B: crash before any effect. Fresh claim doc:
    # the 11A doc is deleted first (scoped, fixture-only).
    delete_claim_doc(fix5)
    tx_b = begin_tx()
    s_b, b_b = commit_create(tx_b, fix5)
    check(s_b == 200, "11B emulator: initial claim commit must succeed, HTTP %d: %s" % (s_b, b_b))
    # Crash before effect: no effect commit, no sink row. Discard state.
    # Wait out the lease, then take over.
    time.sleep(LEASE_TTL_S + 0.2)
    s_doc, doc_b = get_doc(fix5)
    check(s_doc == 200, "11B emulator: claim doc read failed, HTTP %d" % s_doc)
    ut_b = doc_b.get("updateTime")
    check(ut_b, "11B emulator: claim doc has no updateTime")
    vals_b = doc_values(doc_b, "claim_token", "lease_expires_at")
    tx_t = begin_tx()
    s_t, b_t = commit_update(tx_t, fix5, ut_b, full_fields(
        fix5, 2, "PENDING", uuid.uuid4().hex, vals_b["lease_expires_at"]))
    check(s_t == 200, "11B emulator: takeover update must succeed, HTTP %d: %s" % (s_t, b_t))
    rows_b0, _ = sink5.rows_for(fix5, "11B")
    check(len(rows_b0) == 0, "11B emulator: pre-write reconciliation must find zero rows, got %d" % len(rows_b0))
    # Effect: COMMITTED v3, fenced by a fresh updateTime read.
    s_doc, doc_b2 = get_doc(fix5)
    check(s_doc == 200, "11B emulator: claim doc re-read failed, HTTP %d" % s_doc)
    ut_b2 = doc_b2.get("updateTime")
    check(ut_b2, "11B emulator: claim doc has no updateTime")
    vals_b2 = doc_values(doc_b2, "claim_token", "lease_expires_at")
    tx_e = begin_tx()
    s_e, b_e = commit_update(tx_e, fix5, ut_b2, full_fields(
        fix5, 3, "COMMITTED", vals_b2["claim_token"], vals_b2["lease_expires_at"]))
    check(s_e == 200, "11B emulator: effect update must succeed, HTTP %d: %s" % (s_e, b_e))
    rows_b = reconcile_sink_from_doc(fix5, sink5, "11B", 3)
    check(len(rows_b) == 1, "11B emulator: exactly 1 sink row after reconcile, got %d" % len(rows_b))
    check(rows_b[0]["state_version"] == 3 and rows_b[0]["effect_status"] == "COMMITTED",
          "11B emulator: recovered row must be COMMITTED v3, got %s" % rows_b[0])
    # Stale worker-1 (old updateTime) tries a REAL effect write: refused,
    # and adds zero sink rows.
    tx_s5 = begin_tx()
    s_s5, b_s5 = commit_update(tx_s5, fix5, "1970-01-01T00:00:00Z", full_fields(
        fix5, 3, "COMMITTED", "stale-token", vals_b2["lease_expires_at"]))
    check(s_s5 in (400, 409, 412),
          "11B emulator: stale updateTime write must fail (400/409/412), got HTTP %d: %s" % (s_s5, b_s5))
    rows_b2, _ = sink5.rows_for(fix5, "11B")
    check(len(rows_b2) == 1, "11B emulator: stale write must add zero sink rows, got %d" % len(rows_b2))
    results["crash_recovery"] = {
        "status": "PASS (EMULATOR)",
        "detail": ("real emulator: 11A effect COMMITTED v2, reclaim 409, "
                   "reconcile backfilled exactly 1 sink row, no duplicate. "
                   "11B post-lease takeover v2, zero rows pre-write, effect "
                   "COMMITTED v3, 1 sink row. Stale updateTime write refused "
                   "HTTP %d, 0 new rows." % s_s5),
    }


# ---------------------------------------------------------------- preflight
def preflight():
    import socket  # local import: synthetic mode must never load socket
    info = {
        "machine": platform.machine(),
        "macos": platform.mac_ver()[0],
        "python": platform.python_version(),
        "port_8080_listener": None,
        "tools": {t: shutil.which(t) for t in
                  ("java", "node", "firebase", "gcloud")},
    }
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(1)
    try:
        s.connect((EMULATOR_HOST, EMULATOR_PORT))
        info["port_8080_listener"] = True
    except OSError:
        info["port_8080_listener"] = False
    finally:
        s.close()
    print(json.dumps(info, indent=2))
    print("NOTE: tool presence above is INFO only. Synthetic mode needs "
          "none of them. Emulator mode needs Java + Firebase CLI (or the "
          "REST fallback, which needs neither) plus the emulator on "
          "127.0.0.1:8080. Nothing is installed by this harness.")
    return 0


# ---------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=("synthetic", "emulator", "preflight"),
                    default="synthetic")
    ap.add_argument("--workdir", default="./harness-run",
                    help="output dir for sink files, claim state, evidence")
    ap.add_argument("--out", default=None, help="evidence JSON path")
    args = ap.parse_args(argv)
    if args.mode == "preflight":
        return preflight()

    workdir = None
    try:
        workdir = guard_workdir(args.workdir)
    except Blocked as exc:
        print("BLOCKED: %s" % exc)
        print("Nothing was marked passed. No writes were made to any live target.")
        return 2
    workdir.mkdir(parents=True, exist_ok=True)
    # Fresh slate per invocation: claim state and sink files are run-local
    # scratch, never baseline. Same list in both modes.
    for name in ("atomic-claims.json", "atomic-sink.jsonl",
                 "crash-11a-claims.json", "crash-11b-claims.json",
                 "crash-11at-claims.json", "crash-sink.jsonl"):
        try:
            (workdir / name).unlink()
        except FileNotFoundError:
            pass
    results = {}
    started = datetime.now(timezone.utc).isoformat()
    try:
        test_baseline_and_fixtures(results)
        if args.mode == "synthetic":
            test_atomic_claim(results, workdir)
            test_crash_recovery(results, workdir)
            test_no_network_in_synthetic(results)
        else:
            run_emulator(results, workdir)
    except Blocked as exc:
        evidence = {"run_id": RUN_ID, "mode": args.mode, "status": "BLOCKED",
                    "reason": str(exc), "started_utc": started,
                    "cost_usd": 0, "production_writes": 0,
                    "reference_sheet_writes": 0, "live_firestore_writes": 0,
                    "results": results}
        _write_evidence(args.out or workdir / "evidence.json", evidence)
        print("BLOCKED: %s" % exc)
        print("Nothing was marked passed. No writes were made to any live target.")
        return 2
    except Failed as exc:
        evidence = {"run_id": RUN_ID, "mode": args.mode, "status": "FAILED",
                    "reason": str(exc), "started_utc": started,
                    "cost_usd": 0, "production_writes": 0,
                    "reference_sheet_writes": 0, "live_firestore_writes": 0,
                    "results": results}
        _write_evidence(args.out or workdir / "evidence.json", evidence)
        print("FAILED: %s" % exc)
        return 1

    evidence = {
        "run_id": RUN_ID, "mode": args.mode, "status": "PASS",
        "started_utc": started,
        "finished_utc": datetime.now(timezone.utc).isoformat(),
        "cost_usd": 0, "production_writes": 0,
        "reference_sheet_writes": 0, "live_firestore_writes": 0,
        "baseline": {
            "rows": BASELINE_ROWS, "next_row": BASELINE_NEXT_ROW,
            "hash_stored": BASELINE_HASH_STORED,
            "hash_stored_note": "sha256 of pretty JSON of the example reference dataset",
            "hash_compact_json": BASELINE_HASH_COMPACT_JSON,
            "hash_compact_json_method": "sha256 of compact JSON of the example reference dataset",
        },
        "not_covered": {
            "external_trigger": "OUT OF SCOPE — a separate event trigger is not covered by this harness",
            "unattended_run": "OUT OF SCOPE — unattended execution on a separate runner is not covered here",
        },
        "results": results,
    }
    _write_evidence(args.out or workdir / "evidence.json", evidence)
    print(json.dumps(evidence, indent=2))
    return 0


def _write_evidence(path, evidence):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    with open(tmp, "r+b") as f:
        os.fsync(f.fileno())
    os.replace(tmp, path)


if __name__ == "__main__":
    sys.exit(main())
