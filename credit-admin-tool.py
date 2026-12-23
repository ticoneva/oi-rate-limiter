"""
title: Credit Usage Admin Tool
author: Vinci Chow
author_url: https://github.com/ticoneva
version: 0.8.2
license: MIT

Admin-only companion to the Rate and Credit Limit Filter. Queries a user's
credit consumption (per rate-limiter namespace), adjusts it with manual
credit grants/charges, and clears their credit records. Reads the same
Redis keys the filter writes (oi-rate-limiter:{namespace}:{user}:credits),
so this tool must point at the same redis_url and share the namespaces you
want to inspect.

Permissions: admins may query, adjust, and clear anyone's usage; everyone
else may query only their own (an empty user parameter means "me"). All
modifications require confirm=true. Non-admins never see other users'
names or emails in errors.

User resolution calls Open WebUI's user repository and handles both the
pre-0.9 sync API and the 0.9+ async API; lookup failures are reported as
error strings rather than silently falling back to a raw-ID Redis query.
"""

import inspect
import re
import time
from typing import Optional, Tuple
from pydantic import BaseModel, Field

# Resolve a user by email/name in addition to raw ID, when Open WebUI's
# user model is importable (i.e. when running inside Open WebUI).
try:
    from open_webui.models.users import Users
except ImportError:
    Users = None


class UserLookupError(ValueError):
    """A user query matched several users, or the Open WebUI user backend
    raised while resolving — both are surfaced to the caller instead of
    silently falling back to treating the query as a raw user ID."""


def _display(resolved: dict) -> str:
    """'Name <email>' when both are known, else whichever we have."""
    name, email = resolved.get("name", ""), resolved.get("email", "")
    if name and email and name != email:
        return f"{name} <{email}>"
    return name or email or resolved.get("id", "?")


class Tools:
    class Valves(BaseModel):
        redis_url: str = Field(
            default="redis://redis-valkey:6379/0",
            description="Redis URL — must match the rate limiter filter's redis_url.",
        )
        session_window_minutes: int = Field(
            default=300,
            description="Session window to report against; must match the filter's valve for exact percentages.",
        )
        credit_window_minutes: int = Field(
            default=10080,
            description="Weekly window to report against; must match the filter's valve for exact percentages.",
        )
        credits_per_session: Optional[int] = Field(
            default=10000,
            description=(
                "Session-window credit budget to report usage against. Must "
                "match the filter's valve of the same name for exact "
                "percentages; None reports the window without a budget."
            ),
        )
        sliding_window_credits: Optional[int] = Field(
            default=50000,
            description=(
                "Weekly-window credit budget to report usage against. Must "
                "match the filter's valve of the same name for exact "
                "percentages; None reports the window without a budget."
            ),
        )
        window_mode: str = Field(
            default="fixed-anchor",
            description=(
                "Weekly-window mode — must match the filter's window_mode "
                "valve. fixed-anchor: usage counts from the user's period "
                "anchor and the budget resets when the period rolls over; "
                "the report shows the reset time. sliding: usage counts over "
                "the trailing week and an over-budget window shows a "
                "recovery projection."
            ),
        )

    def __init__(self):
        self.valves = self.Valves()
        self._redis: Optional["redis.Redis"] = None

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

    async def _resolve_user(self, query: str) -> Optional[dict]:
        """Accept a raw user ID, email, or name; return the Open WebUI user
        dict when resolvable, else None. Raises UserLookupError on
        ambiguous name matches or backend errors, so the caller can report
        them instead of silently querying Redis with a bad user ID."""
        if Users is None:
            return None

        async def run(fn, *args, **kwargs):
            """Call a Users method, handling Open WebUI's async transition:
            v0.9.0+ made the user repository async, while v0.8.x is sync.
            A sync call against an async method returns a bare coroutine
            (then fails on attribute access), so detect and await it."""
            result = fn(*args, **kwargs)
            if inspect.iscoroutine(result):
                result = await result
            return result

        # 1. Exact ID
        try:
            user = await run(Users.get_user_by_id, query)
            if user:
                return {"id": user.id, "name": user.name, "email": user.email}
        except UserLookupError:
            raise
        except Exception as e:
            raise UserLookupError(
                f"looking up user ID '{query}' in Open WebUI failed: {e!r}"
            )
        # 2. Exact email
        try:
            user = await run(Users.get_user_by_email, query)
            if user:
                return {"id": user.id, "name": user.name, "email": user.email}
        except UserLookupError:
            raise
        except Exception as e:
            raise UserLookupError(
                f"looking up email '{query}' in Open WebUI failed: {e!r}"
            )
        # 3. Name/email search via get_users (ilike substring over name
        # and email, case-insensitive). An exact name match wins over
        # substring hits so "llm" resolves even if "llm-bot" also exists;
        # otherwise multiple matches are an error listing the candidates.
        try:
            result = await run(Users.get_users, filter={"query": query})
            users = result.get("users", []) if isinstance(result, dict) else []
            matches = [u for u in users if u.name.lower() == query.lower()] or users
            if len(matches) == 1:
                u = matches[0]
                return {"id": u.id, "name": u.name, "email": u.email}
            if len(matches) > 1:
                names = ", ".join(f"{u.name} <{u.email}>" for u in matches[:10])
                raise UserLookupError(
                    f"'{query}' matches {len(matches)} users: {names}. "
                    "Use the exact email or user ID."
                )
        except UserLookupError:
            raise
        except Exception as e:
            raise UserLookupError(
                f"searching users for '{query}' in Open WebUI failed: {e!r}"
            )
        return None

    @staticmethod
    def _member_usage(member: str):
        """Parse '{ts}:{uuid}:{uncached_in}:{cached_in}:{out}:{charged}'.
        Returns (ts, uncached, cached, out, charged, is_adjustment) or None.
        charged is fractional (float) since filter v1.1.0; legacy integer
        records parse identically. Manual adjustments written by
        adjust_credit_usage use an 'adj-{reason}' uuid segment and 0 token
        counts."""
        parts = member.split(":")
        if len(parts) != 6:
            return None
        try:
            return (
                float(parts[0]),
                int(parts[2]),
                int(parts[3]),
                int(parts[4]),
                float(parts[5]),
                parts[1].startswith("adj-"),
            )
        except ValueError:
            return None

    @staticmethod
    def _require_admin(__user__: Optional[dict]) -> Optional[str]:
        """Return an error string if the caller is not an admin."""
        if not __user__ or __user__.get("role") != "admin":
            return "Error: this tool is restricted to administrators."
        return None

    @staticmethod
    def _fmt(amount: float) -> str:
        """Credit amounts are fractional since filter v1.1.0. Show two
        decimals, dropping the fraction for whole-credit totals so legacy
        records report exactly as before."""
        if abs(amount - round(amount)) < 1e-9:
            return f"{round(amount):d}"
        return f"{amount:.2f}"

    @staticmethod
    def _recovery_seconds(records, limit: float, win_secs: float, now: float):
        """Seconds until the window's committed credits drop below `limit`,
        given (ts, charged) pairs already restricted to the window. Mirrors
        the filter's wait computation: the limit lifts when the *cumulative*
        charge of records aging out exceeds the overage — not when the oldest
        single record expires. Returns None when already under budget or when
        no projection can be made."""
        committed = sum(c for _, c in records)
        overage = committed - limit
        # overage == 0 (exactly at limit) still blocks the user — the filter
        # limits at used >= limit — so project the first record's expiry;
        # only a strict surplus means there is nothing to recover from.
        if overage < 0 or not records:
            return None
        ordered = sorted(records)
        cum = 0.0
        for ts, charge in ordered:
            cum += charge
            if cum > overage:
                return max(1, ts + win_secs - now)
        return max(1, ordered[-1][0] + win_secs - now)

    @staticmethod
    def _fmt_duration(secs: float) -> str:
        """Human wait duration: days / hours / minutes, one decimal."""
        if secs >= 86400:
            return f"{secs / 86400:.1f} days"
        if secs >= 3600:
            return f"{secs / 3600:.1f} hours"
        return f"{max(1, secs / 60):.0f} min"

    @staticmethod
    def _fmt_recovery_time(secs: float) -> str:
        """Absolute local recovery time with weekday (e.g. 'Wed 09:42 PM'),
        so multi-day waits are unambiguous."""
        from datetime import datetime, timedelta

        return (datetime.now() + timedelta(seconds=secs)).strftime("%a %I:%M %p")

    @staticmethod
    def _caller_is_admin(__user__: Optional[dict]) -> bool:
        """Open WebUI passes __user__ as a flat model_dump() dict with
        id/name/email/role at the top level (verified v0.8.10 and v0.11.0)."""
        if not __user__:
            return False
        return __user__.get("role") == "admin"

    async def _target_user(
        self, user: str, __user__: Optional[dict]
    ) -> Tuple[Optional[dict], Optional[str]]:
        """Resolve which account an operation targets and how to display it.

        Returns (resolved, error). Admins may target anyone (empty `user`
        means themselves); non-admins are pinned to their own account — the
        `user` parameter is ignored entirely, so a non-admin cannot read or
        modify another account by naming it. Non-admins also never see
        candidate names/emails from ambiguity errors."""
        if self._caller_is_admin(__user__):
            if not user:
                caller = __user__ or {}
                resolved = {
                    "id": caller.get("id", ""),
                    "name": caller.get("name", ""),
                    "email": caller.get("email", ""),
                }
                if not resolved["id"]:
                    return None, "Error: could not determine your account."
                return resolved, None
            try:
                resolved = await self._resolve_user(user)
            except UserLookupError as e:
                return None, f"Error: {e}"
            if resolved is not None:
                return resolved, None
            if Users is not None:
                # The user backend is importable but found no match — a
                # typo'd name would otherwise silently query the wrong
                # (nonexistent) Redis key.
                return None, (
                    f"Error: no Open WebUI user found for '{user}'. "
                    "Use an exact ID, email, or unique name."
                )
            # open_webui not importable (module renamed? running outside
            # Open WebUI?) — best effort: treat the query as a raw user ID.
            return {"id": user, "name": user, "email": ""}, None
        # Non-admin: always self
        caller = __user__ or {}
        if not caller.get("id"):
            return None, "Error: could not determine your account."
        if user and user.strip() and user.strip() != caller.get("id"):
            # Don't confirm whether the named user exists, or reveal their
            # name/email — just refuse.
            return None, (
                "Error: you can only view your own credit usage. "
                "Leave the user parameter empty to see your own."
            )
        resolved = {
            "id": caller.get("id", ""),
            "name": caller.get("name", ""),
            "email": caller.get("email", ""),
        }
        return resolved, None

    def _namespaces_for_user(self, r, user_id: str):
        """All namespaces that have credit records for this user."""
        found = []
        for key in r.scan_iter(match=f"oi-rate-limiter:*:{user_id}:credits"):
            # oi-rate-limiter:{ns...}:{user_id}:credits — user_id is the
            # second-to-last segment; ns may itself contain ':' if a
            # rate_limiter_id does, so split from both ends.
            body = key[len("oi-rate-limiter:") : -len(":credits")]
            ns = body.rsplit(":", 1)[0]
            found.append((ns, key))
        return found

    async def query_credit_usage(
        self,
        user: str = "",
        namespace: str = "",
        __user__: Optional[dict] = None,
    ) -> str:
        """
        Query a user's credit usage recorded by the rate limiter filter.
        Admins may query anyone; everyone else sees only their own usage —
        leave user empty to mean yourself.

        :param user: Open WebUI user ID, email, or name (admin-only; must match uniquely). Non-admins: leave empty to see your own usage.
        :param namespace: Rate limiter namespace (model ID or rate_limiter_id). Leave empty to report all namespaces the user has records in.
        :return: Formatted usage summary per namespace and window.
        """
        resolved, err = await self._target_user(user, __user__)
        if err:
            return err

        try:
            return await self._query_impl(resolved, namespace)
        except Exception as e:
            return f"Error querying credit usage: {e}"

    async def _query_impl(self, resolved: dict, namespace: str) -> str:
        r = self._get_redis()
        user_id = resolved["id"]
        display = _display(resolved)

        now = time.time()
        week_secs = self.valves.credit_window_minutes * 60
        fixed_mode = str(self.valves.window_mode).strip() != "sliding"

        windows = [
            (
                "session (5h)",
                self.valves.session_window_minutes * 60,
                self.valves.credits_per_session,
                False,
            ),
            (
                "week",
                week_secs,
                self.valves.sliding_window_credits,
                fixed_mode,
            ),
            ("all time", None, None, False),
        ]

        namespaces = self._namespaces_for_user(r, user_id)
        if namespace:
            namespaces = [(ns, k) for ns, k in namespaces if ns == namespace.strip()]
        if not namespaces:
            hint = (
                " Try querying without a namespace to see where this user has records."
                if namespace
                else ""
            )
            return f"No credit records found for {display}.{hint}"
        if not namespace:
            namespaces.sort(key=lambda x: x[0])

        lines = [f"Credit usage for {display}:"]
        for ns, key in namespaces:
            # Fixed-anchor weekly: the filter's per-user period anchor. When
            # present, weekly usage counts from it and the budget resets at
            # anchor + week; absent means the user's period starts with
            # their next request (fresh anchor) — their prior records don't
            # count toward the current period.
            anchor = None
            if fixed_mode:
                raw = r.get(f"oi-rate-limiter:{ns}:{user_id}:anchor:weekly")
                if raw:
                    try:
                        anchor = float(raw)
                    except ValueError:
                        anchor = None
                # A period already past its end reads as reset-pending: the
                # filter will roll the anchor on the user's next request.
                if anchor is not None and now >= anchor + week_secs:
                    reset_pending = True
                else:
                    reset_pending = False
            else:
                reset_pending = False

            members = r.zrange(key, 0, -1, withscores=True)
            parsed = [self._member_usage(m) for m, _ in members]
            parsed = [p for p in parsed if p is not None]
            if not parsed:
                lines.append(f"\n[{ns}] no parseable records")
                continue

            total_charged = sum(p[4] for p in parsed)
            total_in = sum(p[1] + p[2] for p in parsed)
            total_cached = sum(p[2] for p in parsed)
            total_out = sum(p[3] for p in parsed)
            cache_rate = (total_cached / total_in * 100) if total_in else 0
            adjustments = [p for p in parsed if p[5]]
            requests = [p for p in parsed if not p[5]]

            lines.append(f"\n[{ns}]")
            lines.append(
                f"  records: {len(parsed)}, total charged: {self._fmt(total_charged)} credits"
            )
            lines.append(
                f"  tokens: {total_in} input ({total_cached} cached, "
                f"{cache_rate:.0f}% hit rate), {total_out} output"
            )
            if adjustments:
                net = sum(p[4] for p in adjustments)
                sign = "+" if net >= 0 else "-"
                lines.append(
                    f"  manual adjustments: {len(adjustments)}, "
                    f"net {sign}{self._fmt(abs(net))} credits (included in the totals above)"
                )
            for label, win_secs, limit, is_fixed_week in windows:
                if win_secs is None:
                    subset = parsed
                    reqs = requests
                elif is_fixed_week and anchor is not None:
                    # Count from the period anchor, not the trailing week.
                    subset = [p for p in parsed if p[0] >= anchor]
                    reqs = [p for p in requests if p[0] >= anchor]
                elif is_fixed_week:
                    # No anchor yet: the user's current period hasn't started
                    # (it begins with their next request), so prior records
                    # are outside it.
                    subset = []
                    reqs = []
                else:
                    subset = [p for p in parsed if p[0] > now - win_secs]
                    reqs = [p for p in requests if p[0] > now - win_secs]
                charged = sum(p[4] for p in subset)
                summary = f"  {label}: {self._fmt(charged)} credits"
                if limit is not None and limit > 0:
                    # Mirror the filter's status-line phrasing so chat
                    # answers match what users see on their requests.
                    pct = charged / limit * 100
                    summary += (
                        f" of {self._fmt(limit)} budget ({pct:.1f}%)"
                    )
                    if is_fixed_week:
                        # Fixed-anchor: the reset time is exact.
                        if anchor is not None:
                            reset_in = anchor + week_secs - now
                            if reset_pending:
                                summary += (
                                    " — period ended, budget resets with "
                                    "the user's next request"
                                )
                            elif reset_in > 0:
                                summary += (
                                    f" — resets in {self._fmt_duration(reset_in)} "
                                    f"({self._fmt_recovery_time(reset_in)})"
                                )
                        # No anchor: nothing to reset from yet.
                    elif charged >= limit:
                        # Sliding over budget: project when aged-out credits
                        # bring usage back under (records only — the tool
                        # does not read the filter's holds, so a hold-driven
                        # overage shows a projection based on committed
                        # records, which ages out no later).
                        win_records = [(p[0], p[4]) for p in subset]
                        recover = self._recovery_seconds(
                            win_records, limit, win_secs, now
                        )
                        if recover is not None:
                            summary += (
                                f" — over budget, recovers in "
                                f"{self._fmt_duration(recover)} "
                                f"({self._fmt_recovery_time(recover)})"
                            )
                summary += f" over {len(reqs)} requests"
                lines.append(summary)

        return "\n".join(lines)

    async def clear_credit_usage(
        self,
        user: str,
        namespace: str = "",
        confirm: bool = False,
        __user__: Optional[dict] = None,
    ) -> str:
        """
        Clear a user's recorded credit usage (and any pending holds and
        in-flight slots). The user's budget and concurrency slots reset
        immediately for the cleared namespaces.
        Admin-only.

        :param user: Open WebUI user ID, email, or name (must match uniquely).
        :param namespace: Rate limiter namespace to clear. Leave empty to clear ALL namespaces for the user.
        :param confirm: Must be True for the deletion to happen; protects against accidental model-triggered calls.
        :return: Summary of what was cleared.
        """
        denied = self._require_admin(__user__)
        if denied:
            return denied
        if not confirm:
            return (
                "No changes made — call again with confirm=true to actually delete "
                "credit records. This resets the user's budget to full."
            )

        resolved, err = await self._target_user(user, __user__)
        if err:
            return err

        try:
            return await self._clear_impl(resolved, namespace)
        except Exception as e:
            return f"Error clearing credit usage: {e}"

    async def _clear_impl(self, resolved: dict, namespace: str) -> str:
        r = self._get_redis()
        user_id = resolved["id"]
        display = _display(resolved)

        targets = self._namespaces_for_user(r, user_id)
        if namespace:
            targets = [(ns, k) for ns, k in targets if ns == namespace.strip()]
        if not targets:
            return f"No credit records found for {display}"
        if not namespace:
            # An un-namespaced clear also sweeps hold and in-flight keys, so
            # credit holds and the concurrency limit do not keep blocking a
            # cleared user (in-flight slots are the escape hatch for leaked
            # slots from cancelled requests).
            hold_keys = list(r.scan_iter(match=f"oi-rate-limiter:*:{user_id}:holds"))
            inflight_keys = list(
                r.scan_iter(match=f"oi-rate-limiter:*:{user_id}:inflight")
            )
            anchor_keys = list(
                r.scan_iter(match=f"oi-rate-limiter:*:{user_id}:anchor:*")
            )
        else:
            hold_keys = [f"oi-rate-limiter:{namespace.strip()}:{user_id}:holds"]
            inflight_keys = [
                f"oi-rate-limiter:{namespace.strip()}:{user_id}:inflight"
            ]
            anchor_keys = [
                f"oi-rate-limiter:{namespace.strip()}:{user_id}:anchor:weekly"
            ]

        deleted_credits = 0
        for _, key in targets:
            deleted_credits += r.delete(key)
        deleted_holds = sum(r.delete(k) for k in hold_keys)
        deleted_inflight = sum(r.delete(k) for k in inflight_keys)
        deleted_anchors = sum(r.delete(k) for k in anchor_keys)

        cleared_ns = ", ".join(ns for ns, _ in targets)
        parts = [
            f"Cleared usage for {display}.",
            f"Namespaces: {cleared_ns}",
            f"Deleted keys: {deleted_credits} credit, {deleted_holds} hold, {deleted_inflight} in-flight, {deleted_anchors} window anchor",
        ]
        return ". ".join(parts)

    async def adjust_credit_usage(
        self,
        user: str,
        amount: int,
        reason: str = "",
        namespace: str = "",
        confirm: bool = False,
        __user__: Optional[dict] = None,
    ) -> str:
        """
        Grant or deduct credits for a user by writing a manual adjustment
        record into the rate limiter's credit ledger. Positive amounts add
        budget headroom (refund), negative amounts charge credits (penalty).
        The next filter check reflects it immediately — no restart needed.
        Admin-only.

        :param user: Open WebUI user ID, email, or name (must match uniquely).
        :param amount: Signed credit delta — positive grants, negative charges.
        :param reason: Short note recorded with the entry (e.g. "promotional grant"); kept verbatim in the ledger and shown in usage reports.
        :param namespace: Rate limiter namespace to adjust. Leave empty to adjust ALL namespaces the user has records in.
        :param confirm: Must be True for the change to happen; protects against accidental model-triggered calls.
        :return: Summary of the adjustment.
        """
        denied = self._require_admin(__user__)
        if denied:
            return denied
        try:
            amount = int(amount)
        except (TypeError, ValueError):
            return f"Error: amount must be an integer number of credits."
        if amount == 0:
            return "No changes made — amount is 0."
        if not confirm:
            return (
                "No changes made — call again with confirm=true to apply the "
                f"adjustment of {amount:+d} credits. This immediately changes "
                "the user's remaining budget."
            )

        resolved, err = await self._target_user(user, __user__)
        if err:
            return err

        try:
            return await self._adjust_impl(resolved, amount, reason, namespace)
        except Exception as e:
            return f"Error adjusting credit usage: {e}"

    async def _adjust_impl(
        self, resolved: dict, amount: int, reason: str, namespace: str
    ) -> str:
        r = self._get_redis()
        user_id = resolved["id"]
        display = _display(resolved)

        # Match the filter's ledger format exactly so its summing logic
        # sees the adjustment: '{ts}:{uuid}:{uncached}:{cached}:{out}:{charged}'.
        # The 'adj-' prefix marks manual adjustments in reports; the reason
        # rides along in the uuid segment. Colons would break parsing for
        # both the filter and this tool, so strip them.
        safe_reason = re.sub(r"[^0-9A-Za-z_.-]", "_", reason.strip())[:60]
        ts = time.time()
        member = f"{ts}:adj-{safe_reason or 'manual'}:0:0:0:{amount}"

        targets = self._namespaces_for_user(r, user_id)
        if namespace:
            targets = [(ns, k) for ns, k in targets if ns == namespace.strip()]
        if not targets:
            hint = (
                " Try clearing the namespace or granting without a namespace."
                if namespace
                else ""
            )
            return (
                f"No credit records found for {display} — nothing to adjust. "
                f"An adjustment needs an existing ledger to write into.{hint}"
            )

        with r.pipeline() as pipe:
            for _, key in targets:
                pipe.zadd(key, {member: ts})
                # Keep the ledger alive at least as long as the filter's
                # longest window, mirroring its retention logic.
                retention = max(
                    self.valves.credit_window_minutes,
                    self.valves.session_window_minutes,
                ) * 60
                pipe.expire(key, retention)
            pipe.execute()

        cleared_ns = ", ".join(ns for ns, _ in targets)
        return (
            f"Adjusted credits for {display} by {amount:+d} "
            f"({'refund' if amount > 0 else 'charge'}, reason: "
            f"{safe_reason or 'manual'}). Namespaces: {cleared_ns}. "
            "The change is live immediately."
        )
