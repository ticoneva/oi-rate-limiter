"""
title: Top Model Users Tool
author: Vinci Chow
author_url: https://github.com/ticoneva
version: 0.3.1
license: MIT

Admin-only leaderboard built on the same Redis ledger the rate limiter
filter writes (oi-rate-limiter:{namespace}:{user}:credits). Ranks users by
credits charged within a time window instead of request counts: the
filter's request-count keys were removed in v1.0.0 when budgets moved to
fractional credits, so "top user" now means "most credits spent". Point
redis_url at the filter's redis_url and the two see the same data.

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
from typing import Optional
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
