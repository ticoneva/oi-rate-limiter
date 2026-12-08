"""
title: Top Model Users Tool
author: Vinci Chow
author_url: https://github.com/ticoneva
version: 0.4.0
license: MIT

Admin-only leaderboard and live concurrency monitor built on the same Redis
ledger the rate limiter filter writes
(oi-rate-limiter:{namespace}:{user}:credits, :inflight, :holds).
- get_top_model_users: ranks users by credits charged within a look-back window.
- get_inflight_users: ranks users by live in-flight requests right now, with
  per-namespace counts, web vs API split, idle age, and pending credit holds.

Point redis_url (and in_flight_ttl_minutes / hold_ttl_minutes) at the filter's
valves and the two see the same data.

v0.3.0 is a rewrite for the credit-era key layout: the pre-v1.0.0 key had
no suffix and the user id as its last segment; every key now ends in
:credits/:inflight/:holds/etc., so this tool matches *:{user}:credits and
takes the user id from the second-to-last segment. It also adopts the
admin tool's hardened Redis client (socket_keepalive +
health_check_interval, against the Valkey `timeout 1800` reaping that
surfaces as Broken pipe on idle pools) and its sync/async-agnostic user
resolution (Open WebUI made the user repository async in v0.9.0).
"""

import inspect
import re
import time
from typing import Optional, Tuple
from pydantic import BaseModel, Field

# Resolve user ids to display names when running inside Open WebUI.
try:
    from open_webui.models.users import Users
except ImportError:
    Users = None


class Tools:
    class Valves(BaseModel):
        priority: int = Field(
            default=0, description="Priority level for the tool operations."
        )
        redis_url: str = Field(
            default="redis://redis-valkey:6379/0",
            description="Redis URL — must match the rate limiter filter's redis_url.",
        )
        in_flight_ttl_minutes: int = Field(
            default=5,
            description=(
                "Silence window (minutes) after which an in-flight slot is "
                "considered stale — must match the rate limiter filter's "
                "in_flight_ttl_minutes valve."
            ),
        )
        hold_ttl_minutes: int = Field(
            default=15,
            description=(
                "Lifespan (minutes) of a pending credit hold — must match the "
                "rate limiter filter's hold_ttl_minutes valve."
            ),
        )

    def __init__(self):
        self.valves = self.Valves()
        self._redis: Optional["redis.Redis"] = None
        self._names: dict = {}
        self._missing_names: set = set()

    def _get_redis(self):
        if self._redis is None:
            import redis as _redis

            # socket_keepalive + health_check_interval: PING a pooled
            # connection idle >=30s before reuse; if the server reaped it
            # (e.g. Valkey `timeout`), redis-py reconnects transparently
            # instead of surfacing "Error 32 ... Broken pipe".
            self._redis = _redis.from_url(
                self.valves.redis_url,
                decode_responses=True,
                socket_keepalive=True,
                health_check_interval=30,
            )
        return self._redis

    @staticmethod
    def _parse_window(time_window: str) -> int:
        """Parses a time string like '1h' or '30m' into seconds."""
        match = re.match(r"^(\d+)([smhdw])$", (time_window or "").strip().lower())
        if not match:
            raise ValueError(
                "Time window must be like '30m', '1h', '2d', or '1w' "
                f"(got '{time_window}')"
            )

        value, unit = int(match.group(1)), match.group(2)
        return value * {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[unit]

    async def _name_for(self, user_id: str) -> str:
        """Display name for a user id, or the id itself when Open WebUI is
        unavailable or lookup fails. Handles both the pre-0.9 sync user
        repository and the 0.9+ async one; failures degrade to the raw id
        (a leaderboard is a read-only overview, so a soft fallback is
        preferable to failing the whole listing)."""
        if user_id in self._names:
            return self._names[user_id]
        if Users is None or user_id in self._missing_names:
            return user_id

        async def run(fn, *args, **kwargs):
            result = fn(*args, **kwargs)
            if inspect.iscoroutine(result):
                result = await result
            return result

        try:
            user = await run(Users.get_user_by_id, user_id)
        except Exception:
            user = None
        name = getattr(user, "name", "") or user_id
        self._names[user_id] = name
        if user is None:
            self._missing_names.add(user_id)
        return name

    @staticmethod
    def _member_charged(member: str) -> Optional[float]:
        """Parse '{ts}:{uuid}:{uncached}:{cached}:{out}:{charged}' — the
        filter's exact ledger format since v1.1.0 (charged is fractional;
        legacy whole-credit records serialize as integers and parse
        identically). Returns the charged amount, or None for malformed
        members (e.g. corrupted entries)."""
        parts = member.split(":")
        if len(parts) != 6:
            return None
        try:
            return float(parts[5])
        except ValueError:
            return None

    @staticmethod
    def _fmt(amount: float) -> str:
        """Credit amounts are fractional. Show two decimals, dropping the
        fraction for whole-credit totals so legacy records report exactly
        as before."""
        if abs(amount - round(amount)) < 1e-9:
            return f"{round(amount):d}"
        return f"{amount:.2f}"

    @staticmethod
    def _parse_key_ns_user(key: str, suffix: str) -> Optional[Tuple[str, str]]:
        """Extract (namespace, user_id) from 'oi-rate-limiter:{ns}:{user}{suffix}'.
        Namespace may itself contain ':' (rate_limiter_id is free text), so we
        strip the fixed prefix/suffix and split once from the right."""
        prefix = "oi-rate-limiter:"
        if not (key.startswith(prefix) and key.endswith(suffix)):
            return None
        body = key[len(prefix) : -len(suffix)]
        if ":" not in body:
            return None
        ns, user_id = body.rsplit(":", 1)
        if not ns or not user_id:
            return None
        return ns, user_id

    @staticmethod
    def _is_api_member(member: str) -> bool:
        """Web UI slots are '{chat_id}:{message_id}'; bare API turns are
        'api:{turn_id}' (or legacy colon-less UUIDs)."""
        return member.startswith("api:") or ":" not in member

    @staticmethod
    def _hold_amount(member: str) -> Optional[float]:
        """Parse '{ts}:{uuid}:{amount}' from a :holds zset."""
        parts = member.split(":")
        if len(parts) != 3:
            return None
        try:
            return float(parts[2])
        except ValueError:
            return None

    @staticmethod
    def _fmt_age(seconds: float) -> str:
        """Compact human duration for idle-since age (e.g. '3s', '1m 40s')."""
        secs = max(0, int(round(seconds)))
        if secs < 60:
            return f"{secs}s"
        mins, rem = divmod(secs, 60)
        if mins < 60:
            return f"{mins}m {rem:02d}s" if rem else f"{mins}m"
        hours, mins = divmod(mins, 60)
        return f"{hours}h {mins:02d}m" if mins else f"{hours}h"

    @staticmethod
    def _require_admin(__user__: Optional[dict]) -> Optional[str]:
        """Return an error string if the caller is not an admin."""
        if not __user__ or __user__.get("role") != "admin":
            return "Error: this tool is restricted to administrators."
        return None

    async def get_top_model_users(
        self,
        model_prefix: str = "",
        top_n: int = 10,
        time_window: str = "1h",
        __user__: Optional[dict] = None,
    ) -> str:
        """
        Rank users by credits charged under the rate limiter's shared
        credit ledger within a time window. Use this to see who has been
        consuming a model's (or all models') budget the most. Admin-only.

        :param model_prefix: Rate limiter namespace (model ID or rate_limiter_id) to filter by — matched as a prefix, so a partial ID covers all its variants. Leave empty to rank across all namespaces.
        :param top_n: The maximum number of top users to show. Defaults to 10.
        :param time_window: The window counting backwards from now (e.g. '30m', '1h', '2d', '1w'). Defaults to '1h'.
        :return: A formatted leaderboard of users and their charged credits.
        """
        denied = self._require_admin(__user__)
        if denied:
            return denied

        try:
            window_seconds = self._parse_window(time_window)
        except ValueError as e:
            return f"Error: {str(e)}"

        try:
            top_n = int(top_n)
        except (TypeError, ValueError):
            return "Error: top_n must be an integer."
        if top_n <= 0:
            return "Error: top_n must be positive."

        import time as _time

        now = _time.time()

        try:
            r = self._get_redis()
        except Exception as e:
            return f"Error connecting to Redis: {e}"

        # Ledger keys are oi-rate-limiter:{ns}:{user_id}:credits. ns may
        # itself contain ':' (rate_limiter_id is free text), so the user id
        # is reliably the second-to-last segment, never parts[-1] (that is
        # always the 'credits' suffix).
        pattern = (
            f"oi-rate-limiter:{model_prefix}*:credits"
            if model_prefix
            else "oi-rate-limiter:*:credits"
        )

        totals = {}
        keys_seen = 0
        users_with_records = set()
        try:
            for key in r.scan_iter(match=pattern):
                user_id = key[: -len(":credits")].rsplit(":", 1)[-1]
                if not user_id:
                    continue
                keys_seen += 1
                charged = 0.0
                seen = False
                for member, score in r.zrange(key, 0, -1, withscores=True):
                    amount = self._member_charged(member)
                    if amount is None:
                        continue
                    users_with_records.add(user_id)
                    # Score and the member's ts segment agree by
                    # construction; either bounds the window. Prefer the
                    # score (no per-member string parse for old records).
                    if score > now - window_seconds:
                        charged += amount
                        seen = True
                if seen:
                    totals[user_id] = totals.get(user_id, 0.0) + charged
        except Exception as e:
            return f"Error querying Redis: {e}"

        # Distinguish the three empty outcomes so the admin can tell a
        # wrong namespace from a too-short window from a corrupt ledger,
        # instead of one opaque "nothing found".
        if not totals:
            where = f" under namespace '{model_prefix}'" if model_prefix else ""
            if keys_seen == 0:
                hint = (
                    " — try leaving model_prefix empty to rank all namespaces"
                    if model_prefix
                    else ""
                )
                return f"No credit ledger found{where}{hint}."
            if users_with_records:
                return (
                    f"Credit records exist for {len(users_with_records)} user(s)"
                    f"{where}, but none within the last {time_window} — "
                    "try a longer time_window."
                )
            return (
                f"Matched {keys_seen} ledger key(s){where}, but none held "
                "parseable credit records."
            )

        ranked = sorted(totals.items(), key=lambda x: x[1], reverse=True)[:top_n]

        lines = [
            f"Top {len(ranked)} users by credits charged in the last "
            f"{time_window} ({model_prefix if model_prefix else 'ALL'}):"
        ]
        for i, (user_id, charged) in enumerate(ranked):
            username = await self._name_for(user_id)
            display = user_id if username == user_id else f"{username} ({user_id})"
            lines.append(f"{i + 1}. {display} — {self._fmt(charged)} credits")

        return "\n".join(lines)

    async def get_inflight_users(
        self,
        model_prefix: str = "",
        top_n: int = 10,
        __user__: Optional[dict] = None,
    ) -> str:
        """
        Show users who currently have requests in flight (actively streaming
        or awaiting completion) under the rate limiter, ranked by live slot
        count. Includes per-namespace breakdown, web UI vs API split, idle
        age since admission or last stream heartbeat, and pending credit holds.
        Admin-only.

        :param model_prefix: Rate limiter namespace (model ID or rate_limiter_id) prefix to filter by. Leave empty to inspect all namespaces.
        :param top_n: Maximum number of users to show. Defaults to 10.
        :return: Formatted snapshot of users with active in-flight requests.
        """
        denied = self._require_admin(__user__)
        if denied:
            return denied

        try:
            top_n = int(top_n)
        except (TypeError, ValueError):
            return "Error: top_n must be an integer."
        if top_n <= 0:
            return "Error: top_n must be positive."

        if self.valves.in_flight_ttl_minutes <= 0:
            return "Error: in_flight_ttl_minutes must be positive."
        if self.valves.hold_ttl_minutes <= 0:
            return "Error: hold_ttl_minutes must be positive."

        now = time.time()
        inflight_cutoff = now - self.valves.in_flight_ttl_minutes * 60
        hold_cutoff = now - self.valves.hold_ttl_minutes * 60

        try:
            r = self._get_redis()
        except Exception as e:
            return f"Error connecting to Redis: {e}"

        pattern = (
            f"oi-rate-limiter:{model_prefix}*:inflight"
            if model_prefix
            else "oi-rate-limiter:*:inflight"
        )

        # Per-user aggregation across matching namespaces.
        users: dict = {}
        keys_seen = 0
        stale_slots = 0
        total_active = 0

        try:
            for key in r.scan_iter(match=pattern):
                parsed = self._parse_key_ns_user(key, ":inflight")
                if parsed is None:
                    continue
                ns, user_id = parsed
                keys_seen += 1

                members = r.zrange(key, 0, -1, withscores=True)
                live_members = []
                for member, score in members:
                    if score > inflight_cutoff:
                        live_members.append((member, score))
                    else:
                        stale_slots += 1

                if not live_members:
                    continue

                entry = users.get(user_id)
                if entry is None:
                    entry = {
                        "total": 0,
                        "web": 0,
                        "api": 0,
                        "namespaces": {},
                        "holds": 0.0,
                        "min_age": None,
                        "max_age": None,
                    }
                    users[user_id] = entry

                for member, score in live_members:
                    entry["total"] += 1
                    total_active += 1
                    if self._is_api_member(member):
                        entry["api"] += 1
                    else:
                        entry["web"] += 1
                    age = max(0.0, now - score)
                    entry["min_age"] = (
                        age if entry["min_age"] is None else min(entry["min_age"], age)
                    )
                    entry["max_age"] = (
                        age if entry["max_age"] is None else max(entry["max_age"], age)
                    )

                entry["namespaces"][ns] = entry["namespaces"].get(ns, 0) + len(
                    live_members
                )

                holds_key = f"oi-rate-limiter:{ns}:{user_id}:holds"
                for h_member in r.zrangebyscore(holds_key, hold_cutoff, "+inf"):
                    amount = self._hold_amount(h_member)
                    if amount is not None:
                        entry["holds"] += amount
        except Exception as e:
            return f"Error querying Redis: {e}"

        if not users:
            where = f" under namespace '{model_prefix}'" if model_prefix else ""
            if stale_slots:
                return (
                    f"No live requests currently in flight{where} "
                    f"({stale_slots} stale slot(s) silent >"
                    f"{self.valves.in_flight_ttl_minutes}m awaiting expiry)."
                )
            if model_prefix and keys_seen == 0:
                return (
                    f"No requests currently in flight{where} "
                    "— try leaving model_prefix empty to check all namespaces."
                )
            return f"No requests currently in flight{where}."

        ranked = sorted(
            users.items(),
            key=lambda kv: (
                -kv[1]["total"],
                -kv[1]["holds"],
                kv[1]["min_age"] if kv[1]["min_age"] is not None else 0.0,
                kv[0],
            ),
        )[:top_n]

        scope = model_prefix if model_prefix else "ALL"
        header = (
            f"In-flight requests ({scope}) — {total_active} active across "
            f"{len(users)} user(s)"
        )
        if len(users) > len(ranked):
            header += f" (showing top {len(ranked)})"
        lines = [f"{header}:"]

        for i, (user_id, info) in enumerate(ranked):
            username = await self._name_for(user_id)
            display = user_id if username == user_id else f"{username} ({user_id})"
            ns_parts = ", ".join(
                f"{ns}: {cnt}"
                for ns, cnt in sorted(
                    info["namespaces"].items(), key=lambda x: (-x[1], x[0])
                )
            )
            min_age = self._fmt_age(info["min_age"] or 0.0)
            max_age = self._fmt_age(info["max_age"] or 0.0)
            age_str = min_age if min_age == max_age else f"{min_age}–{max_age}"
            holds_str = (
                f" | holds: {self._fmt(info['holds'])} credits"
                if info["holds"] > 0
                else ""
            )
            lines.append(
                f"{i + 1}. {display} — {info['total']} in flight "
                f"({info['web']} web, {info['api']} api) "
                f"[{ns_parts}]{holds_str} | last seen {age_str} ago"
            )

        if stale_slots:
            lines.append(
                f"({stale_slots} stale slot(s) silent >"
                f"{self.valves.in_flight_ttl_minutes}m excluded)"
            )

        return "\n".join(lines)
