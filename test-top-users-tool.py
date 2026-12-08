"""Tests for top-users-tool.py simulating the Open WebUI tool runtime.

Run: python3 test-top-users-tool.py
"""

import asyncio
import importlib.util
import os
import sys
import time
import uuid

import fakeredis

_spec = importlib.util.spec_from_file_location(
    "top_users_tool",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "top-users-tool.py"),
)
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
Tools = _mod.Tools

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS: {name}")
    else:
        FAIL += 1
        print(f"  FAIL: {name} {detail}")


def run(coro):
    """Run a tool call to completion (the tool is async)."""
    return asyncio.run(coro)


def make_tool():
    t = Tools()
    t._redis = fakeredis.FakeStrictRedis(decode_responses=True)
    return t


def admin():
    return {"id": "admin-id", "role": "admin", "email": "a@b.c", "name": "Admin"}


def pleb():
    return {"id": "u1", "role": "user", "email": "x@y.z", "name": "Pleb"}


def add_record(t, ns, user_id, uncached, cached, out, charged, age_secs=10):
    """Write a record in the filter's exact member format."""
    key = f"oi-rate-limiter:{ns}:{user_id}:credits"
    ts = time.time() - age_secs
    member = f"{ts}:{uuid.uuid4().hex}:{uncached}:{cached}:{out}:{charged}"
    t._get_redis().zadd(key, {member: ts})


def add_adjustment(t, ns, user_id, amount, reason="manual", age_secs=10):
    """Write a manual adjustment in the admin tool's exact member format."""
    key = f"oi-rate-limiter:{ns}:{user_id}:credits"
    ts = time.time() - age_secs
    member = f"{ts}:adj-{reason}:0:0:0:{amount}"
    t._get_redis().zadd(key, {member: ts})


print("== 1. Permission gating ==")
t = make_tool()
add_record(t, "glm-5.3", "u2", 1000, 0, 100, 42)
out = run(t.get_top_model_users(__user__=pleb()))
check(
    "non-admin refused",
    out.startswith("Error: this tool is restricted to administrators."),
    out,
)
out = run(t.get_top_model_users(__user__=None))
check("missing user dict refused", out.startswith("Error: this tool is restricted"), out)
out = run(t.get_top_model_users(__user__=admin()))
check("admin allowed", "42" in out, out)

print("== 2. Ranking by charged credits, not request counts ==")
t = make_tool()
add_record(t, "glm-5.3", "big", 50000, 0, 5000, 340.5)   # one big request
for i in range(20):  # many small requests, less total credit
    add_record(t, "glm-5.3", "bursty", 10, 0, 1, 1.2)
add_record(t, "glm-5.3", "tiny", 1, 0, 1, 0.003)
out = run(t.get_top_model_users(__user__=admin()))
check(
    "users ranked by total credits",
    out.index("big") < out.index("bursty") < out.index("tiny"),
    out,
)
check("fractional credits summed and shown", "24" in out, out)  # 20 * 1.2
check("count of users listed", "Top 3 users" in out, out)

print("== 3. Window filtering ==")
t = make_tool()
add_record(t, "glm-5.3", "u1", 10, 0, 1, 5, age_secs=60)         # recent
add_record(t, "glm-5.3", "u1", 10, 0, 1, 500, age_secs=3 * 3600)  # 3h old
out = run(t.get_top_model_users(time_window="1h", __user__=admin()))
check("1h window excludes old record", "500" not in out and "5 credits" in out, out)
out = run(t.get_top_model_users(time_window="1d", __user__=admin()))
check("1d window includes both", "505 credits" in out, out)
out = run(t.get_top_model_users(time_window="30m", __user__=admin()))
check("minute windows parse", "5 credits" in out, out)
out = run(t.get_top_model_users(time_window="1w", __user__=admin()))
check("week windows parse", "505 credits" in out, out)

print("== 4. Namespace filtering ==")
t = make_tool()
add_record(t, "glm-5.3", "u1", 10, 0, 1, 11)
add_record(t, "qwen-3.5", "u1", 10, 0, 1, 22)
add_record(t, "glm-4.7-air", "u1", 10, 0, 1, 33)
out = run(t.get_top_model_users(model_prefix="glm-5.3", __user__=admin()))
check(
    "exact namespace prefix excludes others",
    "11 credits" in out and "22" not in out and "33" not in out,
    out,
)
out = run(t.get_top_model_users(model_prefix="glm", __user__=admin()))
check(
    "partial prefix matches all glm namespaces",
    "44 credits" in out and "22" not in out,
    out,
)
out = run(t.get_top_model_users(__user__=admin()))
# u1's records aggregate across all three namespaces: 11 + 22 + 33 = 66.
check("empty prefix spans and aggregates all namespaces", "66 credits" in out, out)

print("== 5. Cross-namespace aggregation ==")
t = make_tool()
add_record(t, "glm-5.3", "u1", 10, 0, 1, 30)
add_record(t, "qwen-3.5", "u1", 10, 0, 1, 40)
add_record(t, "glm-5.3", "u2", 10, 0, 1, 50)
out = run(t.get_top_model_users(__user__=admin()))
check("one user's namespaces summed", "70 credits" in out, out)
check("u1 beats u2", out.index("u1") < out.index("u2"), out)
check("Top 2 users header", "Top 2 users" in out, out)

print("== 6. Non-credit keys ignored (the old bug) ==")
t = make_tool()
r = t._get_redis()
now = time.time()
add_record(t, "glm-5.3", "u1", 10, 0, 1, 42)
# Keys the pre-rewrite tool mis-parsed as users: every suffixed key ends
# in something that is NOT a user id, and string keys (done markers,
# anchors) are not even zsets.
r.zadd(f"oi-rate-limiter:glm-5.3:u1:holds", {f"{now}:{uuid.uuid4().hex}:50": now})
r.zadd(f"oi-rate-limiter:glm-5.3:u1:inflight", {"c1:m1": now})
r.set(f"oi-rate-limiter:glm-5.3:u1:done:c:m", "1", ex=900)
r.set(f"oi-rate-limiter:glm-5.3:u1:anchor:weekly", now)
out = run(t.get_top_model_users(__user__=admin()))
check("no user named 'credits'/'holds'/'inflight' etc.", "User: credits" not in out and "\n1. credits" not in out and "holds" not in out, out)
check("only the real user listed", out.count("\n") == 1 and "42 credits" in out, out)

print("== 7. Colon-bearing namespace (rate_limiter_id with ':') ==")
t = make_tool()
add_record(t, "team:coding-plan", "u1", 10, 0, 1, 60)
out = run(t.get_top_model_users(model_prefix="team", __user__=admin()))
check("user id still extracted correctly", "u1 — 60 credits" in out, out)

print("== 8. Adjustments and malformed records ==")
t = make_tool()
add_record(t, "glm-5.3", "u1", 10, 0, 1, 100)
add_adjustment(t, "glm-5.3", "u1", -30, reason="penalty")
out = run(t.get_top_model_users(__user__=admin()))
check("manual adjustments count toward the total", "70 credits" in out, out)

t = make_tool()
r = t._get_redis()
add_record(t, "glm-5.3", "u1", 10, 0, 1, 42)
ts = time.time()
r.zadd(f"oi-rate-limiter:glm-5.3:u1:credits", {f"garbage-member": ts})
r.zadd(f"oi-rate-limiter:glm-5.3:u1:credits", {f"{ts}:bad:1:1:1:not-a-number": ts})
out = run(t.get_top_model_users(__user__=admin()))
check("malformed members skipped, valid counted", "42 credits" in out, out)

print("== 9. top_n limiting and validation ==")
t = make_tool()
for i in range(5):
    add_record(t, "glm-5.3", f"u{i}", 1, 0, 1, 10 + i)
out = run(t.get_top_model_users(top_n=2, __user__=admin()))
# charges are 10..14 for u0..u4, so the top 2 are u4 (14) and u3 (13).
check("top_n caps the listing", "Top 2 users" in out and "u4 — 14 credits" in out and "u3 — 13 credits" in out, out)
check("users below top_n excluded", "u0" not in out and "u1" not in out and "u2" not in out, out)
check("highest charged first", out.index("u4") < out.index("u3") if "u4" in out else True, out)
out = run(t.get_top_model_users(top_n=0, __user__=admin()))
check("zero top_n rejected", out.startswith("Error:"), out)
out = run(t.get_top_model_users(time_window="banana", __user__=admin()))
check("bad window rejected with hint", out.startswith("Error:") and "banana" in out, out)
out = run(t.get_top_model_users(time_window="5x", __user__=admin()))
check("bad unit rejected", out.startswith("Error:"), out)

print("== 10. Empty ledger and three-way empty diagnosis ==")
t = make_tool()
out = run(t.get_top_model_users(__user__=admin()))
check("empty ledger message", "No credit ledger found" in out, out)
add_record(t, "glm-5.3", "u1", 1, 0, 1, 5, age_secs=3 * 3600)
out = run(t.get_top_model_users(time_window="1h", __user__=admin()))
check(
    "stale records outside window suggest a longer window",
    "none within the last 1h" in out and "try a longer time_window" in out,
    out,
)
out = run(t.get_top_model_users(model_prefix="nonexistent-ns", __user__=admin()))
check(
    "unknown namespace suggests dropping the prefix",
    "No credit ledger found under namespace 'nonexistent-ns'" in out
    and "leaving model_prefix empty" in out,
    out,
)
# keys exist but no parseable members
t = make_tool()
r = t._get_redis()
r.zadd("oi-rate-limiter:glm-5.3:u1:credits", {"garbage": time.time()})
out = run(t.get_top_model_users(__user__=admin()))
check(
    "unparseable records diagnosed separately",
    "Matched 1 ledger key(s)" in out and "no parseable" in out.replace("none held parseable", "no parseable"),
    out,
)

print("== 11. Name resolution via Open WebUI (mocked Users) ==")


class FakeUser:
    def __init__(self, id, name, email):
        self.id, self.name, self.email = id, name, email


class _FakeUsersBase:
    def __init__(self, users):
        self._users = users

    def _by_id(self, q):
        return next((u for u in self._users if u.id == q), None)


class FakeUsersSync(_FakeUsersBase):
    def get_user_by_id(self, q):
        return self._by_id(q)


class FakeUsersAsync(_FakeUsersBase):
    async def get_user_by_id(self, q):
        return self._by_id(q)


for style, FakeUsers in (
    ("sync (v0.8)", FakeUsersSync),
    ("async (v0.9+)", FakeUsersAsync),
):
    print(f"-- name resolution against {style} Users API --")

    _mod.Users = FakeUsers(
        [
            FakeUser("uuid-1", "Alice", "alice@cuhk.edu.hk"),
            FakeUser("uuid-2", "Bob", "bob@cuhk.edu.hk"),
        ]
    )
    t = make_tool()  # fresh tool -> fresh name cache
    add_record(t, "glm-5.3", "uuid-1", 10, 0, 1, 30)
    add_record(t, "glm-5.3", "uuid-2", 10, 0, 1, 20)
    out = run(t.get_top_model_users(__user__=admin()))
    check("names shown for known users", "Alice (uuid-1)" in out and "Bob (uuid-2)" in out, out)
    check("ranking order preserved", out.index("Alice") < out.index("Bob"), out)

    # unknown id (deleted account): degrades to raw id, no error
    t = make_tool()
    add_record(t, "glm-5.3", "deleted-user", 10, 0, 1, 10)
    out = run(t.get_top_model_users(__user__=admin()))
    check("unknown id falls back to raw id", "deleted-user — 10 credits" in out, out)

    # backend raising: degrades to raw id, listing still succeeds
    class ExplodingUsers:
        def get_user_by_id(self, q):
            raise RuntimeError("db down")

    _mod.Users = ExplodingUsers()
    t = make_tool()
    add_record(t, "glm-5.3", "uuid-1", 10, 0, 1, 30)
    out = run(t.get_top_model_users(__user__=admin()))
    check(
        "backend failure degrades to raw id, not an error",
        "uuid-1 — 30 credits" in out,
        out,
    )

_mod.Users = None  # restore

print("== 12. Redis errors surface as strings ==")
t = make_tool()
t._redis = None


class BrokenRedis:
    def __getattr__(self, name):
        raise ConnectionError("redis down")


t._redis = BrokenRedis()
out = run(t.get_top_model_users(__user__=admin()))
check("connection error returned as message, not exception", out.startswith("Error"), out)

print("== 13. Whole vs fractional formatting ==")
check("whole credits drop fraction", Tools._fmt(50.0) == "50", Tools._fmt(50.0))
check("fractional credits keep two decimals", Tools._fmt(50.129) == "50.13", Tools._fmt(50.129))

print("== 14. Window parsing ==")
check("seconds", Tools._parse_window("30s") == 30)
check("minutes", Tools._parse_window("30m") == 1800)
check("hours", Tools._parse_window("2h") == 7200)
check("days", Tools._parse_window("2d") == 172800)
check("weeks", Tools._parse_window("1w") == 604800)
check("whitespace tolerated", Tools._parse_window(" 1h ") == 3600)
try:
    Tools._parse_window("h")
    check("missing number rejected", False)
except ValueError:
    check("missing number rejected", True)

def add_inflight(t, ns, user_id, member, age_secs=5):
    """Write an in-flight slot in the filter's exact zset format."""
    key = f"oi-rate-limiter:{ns}:{user_id}:inflight"
    ts = time.time() - age_secs
    t._get_redis().zadd(key, {member: ts})


def add_hold(t, ns, user_id, amount, age_secs=5):
    """Write a pending hold in the filter's exact zset format."""
    key = f"oi-rate-limiter:{ns}:{user_id}:holds"
    ts = time.time() - age_secs
    member = f"{ts}:{uuid.uuid4().hex}:{amount}"
    t._get_redis().zadd(key, {member: ts})


print("== 15. get_inflight_users: permissions & empty states ==")
t = make_tool()
add_inflight(t, "glm-5.3", "u2", "api:turn1")
out = run(t.get_inflight_users(__user__=pleb()))
check(
    "non-admin refused",
    out.startswith("Error: this tool is restricted to administrators."),
    out,
)
out = run(t.get_inflight_users(__user__=None))
check("missing user dict refused", out.startswith("Error: this tool is restricted"), out)

t_empty = make_tool()
out = run(t_empty.get_inflight_users(__user__=admin()))
check("empty cluster message", out == "No requests currently in flight.", out)
out = run(t_empty.get_inflight_users(model_prefix="glm-5.3", __user__=admin()))
check(
    "empty namespace suggests dropping model_prefix",
    "No requests currently in flight under namespace 'glm-5.3'" in out
    and "leaving model_prefix empty" in out,
    out,
)

print("== 16. get_inflight_users: ranking, web/api split, holds, namespaces ==")
t = make_tool()
# u1: 3 slots across 2 namespaces (1 web, 2 api), holds = 5.5
add_inflight(t, "glm-5.3", "u1", "c1:m1", age_secs=3)
add_inflight(t, "glm-5.3", "u1", "api:t1", age_secs=70)
add_inflight(t, "qwen-3.5", "u1", "api:t2", age_secs=10)
add_hold(t, "glm-5.3", "u1", 3.5)
add_hold(t, "qwen-3.5", "u1", 2.0)

# u2: 2 slots (0 web, 2 api), holds = 10
add_inflight(t, "glm-5.3", "u2", "api:t3", age_secs=5)
add_inflight(t, "glm-5.3", "u2", "api:t4", age_secs=5)
add_hold(t, "glm-5.3", "u2", 10.0)

# u3: 2 slots (2 web, 0 api), holds = 1 (loses tie to u2 on holds)
add_inflight(t, "glm-5.3", "u3", "c2:m1", age_secs=2)
add_inflight(t, "glm-5.3", "u3", "c2:m2", age_secs=2)
add_hold(t, "glm-5.3", "u3", 1.0)

out = run(t.get_inflight_users(__user__=admin()))
check("header shows total active and user count", "7 active across 3 user(s):" in out, out)
check(
    "ranking: u1 (3) > u2 (2, 10 holds) > u3 (2, 1 hold)",
    out.index("u1") < out.index("u2") < out.index("u3"),
    out,
)
check(
    "u1 shows web/api split, namespace breakdown, holds, and age range",
    "3 in flight (1 web, 2 api)" in out
    and "[glm-5.3: 2, qwen-3.5: 1]" in out
    and "holds: 5.50 credits" in out
    and "last seen 3s–1m 10s ago" in out,
    out,
)
check(
    "u2 shows single age when all slots share timestamp",
    "2 in flight (0 web, 2 api)" in out
    and "holds: 10 credits" in out
    and "last seen 5s ago" in out,
    out,
)

# model_prefix filtering + colon-bearing namespace
add_inflight(t, "team:coding-plan", "u4", "api:t5", age_secs=4)
out_glm = run(t.get_inflight_users(model_prefix="glm", __user__=admin()))
check(
    "model_prefix filters to matching namespaces",
    "6 active across 3 user(s)" in out_glm and "qwen-3.5" not in out_glm and "u4" not in out_glm,
    out_glm,
)
out_team = run(t.get_inflight_users(model_prefix="team:", __user__=admin()))
check(
    "colon-bearing namespace parses user_id and namespace cleanly",
    "u4 — 1 in flight (0 web, 1 api) [team:coding-plan: 1]" in out_team,
    out_team,
)

print("== 17. get_inflight_users: silence TTL & hold TTL filtering ==")
t = make_tool()
# One live slot, one stale slot (> 5m), one expired hold (> 15m), one live hold, one malformed hold
add_inflight(t, "glm-5.3", "u1", "c1:m1", age_secs=10)
add_inflight(t, "glm-5.3", "u1", "c1:m-stale", age_secs=600)
add_hold(t, "glm-5.3", "u1", 4.0, age_secs=10)
add_hold(t, "glm-5.3", "u1", 99.0, age_secs=1200)
t._get_redis().zadd("oi-rate-limiter:glm-5.3:u1:holds", {"garbage-hold": time.time()})

out = run(t.get_inflight_users(__user__=admin()))
check("stale slot excluded from live count", "1 in flight" in out, out)
check("stale slot noted in footer", "1 stale slot(s) silent >5m excluded" in out, out)
check("expired and malformed holds excluded", "holds: 4 credits" in out, out)

t_stale_only = make_tool()
add_inflight(t_stale_only, "glm-5.3", "u1", "c1:m-stale", age_secs=600)
out = run(t_stale_only.get_inflight_users(__user__=admin()))
check(
    "stale-only cluster reports stale count instead of active",
    "No live requests currently in flight (1 stale slot(s) silent >5m awaiting expiry)." in out,
    out,
)

print("== 18. get_inflight_users: top_n, validation, name resolution, Redis errors ==")
t = make_tool()
for i in range(4):
    for j in range(i + 1):
        add_inflight(t, "glm-5.3", f"u{i}", f"api:t{j}")
out = run(t.get_inflight_users(top_n=2, __user__=admin()))
check(
    "top_n caps output and header notes truncation",
    "10 active across 4 user(s) (showing top 2):" in out and "u3" in out and "u2" in out and "u0" not in out,
    out,
)
check("invalid top_n rejected", run(t.get_inflight_users(top_n=0, __user__=admin())).startswith("Error:"))

_mod.Users = FakeUsersAsync([FakeUser("uuid-1", "Alice", "alice@cuhk.edu.hk")])
t = make_tool()
add_inflight(t, "glm-5.3", "uuid-1", "c1:m1")
out = run(t.get_inflight_users(__user__=admin()))
check("resolves display name for in-flight user", "Alice (uuid-1) — 1 in flight" in out, out)
_mod.Users = None

t._redis = BrokenRedis()
out = run(t.get_inflight_users(__user__=admin()))
check("Redis error returned as string", out.startswith("Error"), out)

print()
print(f"RESULTS: {PASS} passed, {FAIL} failed")
sys.exit(1 if FAIL else 0)
