"""
title: Rate and Credit Limit Filter
author: Vinci Chow
author_url: https://github.com/ticoneva
funding_url: https://github.com/open-webui
version: 1.6.3
license: MIT
"""

import asyncio
import csv
import fnmatch
import io
import json
import math
import time
import uuid
from datetime import datetime, timedelta
from enum import Enum
from typing import Callable, Awaitable, Any, Optional, Tuple
from pydantic import BaseModel, Field


class StatusUnit(str, Enum):
    """Display unit for the usage status line. The ledger always stores
    fractional credits; this only affects presentation."""

    CREDITS_2DP = "credits"
    MILLI_CREDITS = "milli-credits"
    RAW = "raw"


_UNSET = object()


class Filter:
    class Valves(BaseModel):
        priority: int = Field(
            default=0, description="Priority level for the filter operations."
        )
        max_concurrent_requests: Optional[int] = Field(
            default=10,
            description=(
                "Maximum simultaneous in-flight requests per user. None disables "
                "the concurrency limit. A request holds a slot from admission "
                "until its usage records (stream/outlet hook) or it falls silent "
                "for in_flight_ttl_minutes."
            ),
        )
        in_flight_ttl_minutes: int = Field(
            default=5,
            description=(
                "Silence window after which an in-flight slot is assumed dead "
                "and released. Live streaming responses refresh their slot on "
                "every chunk, so this bounds recovery from cancelled or errored "
                "requests — it is not a maximum request duration."
            ),
        )
        credits_per_minute: Optional[int] = Field(
            default=None,
            description=(
                "Credit budget per minute per user. Credits are weighted tokens: "
                "per-model prices from model_pricing applied to uncached prefill, "
                "cached prefill, and decode. None disables this period."
            ),
        )
        credits_per_session: Optional[int] = Field(
            default=10000,
            description=(
                "Credit budget per session window per user (default 10,000 "
                "credits per 5 hours)."
            ),
        )
        session_window_minutes: int = Field(
            default=300,
            description="Duration of the session credit window in minutes.",
        )
        sliding_window_credits: Optional[int] = Field(
            default=50000,
            description=(
                "Credit budget within the credit sliding window (default "
                "50,000 credits per week)."
            ),
        )
        credit_window_minutes: int = Field(
            default=10080,
            description="Duration of the credit sliding window in minutes.",
        )
        user_credit_overrides: str = Field(
            default="",
            description=(
                "Per-user credit limit overrides, one CSV line per user: "
                "'user, session, week, minute' (user = ID, email, or name). "
                "Leave a field blank to keep the default valve (e.g. "
                "'alice@example.com,,60000' overrides weekly only; "
                "'bob,12000' overrides session only). Use 'none' or "
                "'unlimited' to disable a window for that user. Lines "
                "starting with # are comments."
            ),
        )
        window_mode: str = Field(
            default="fixed-anchor",
            # Select valve: {value,label} options, no description (Open WebUI
            # renders a select description as a duplicated placeholder item —
            # see the status_unit comment above).
            json_schema_extra={
                "input": {
                    "type": "select",
                    "options": [
                        {
                            "value": "fixed-anchor",
                            "label": (
                                "fixed-anchor — weekly budget resets fully every "
                                "7 days, period anchored to the user's first "
                                "request (z.ai / OpenAI Codex subscription "
                                "semantics)"
                            ),
                        },
                        {
                            "value": "sliding",
                            "label": (
                                "sliding — weekly budget counts credits spent in "
                                "the trailing 7 days; recovers gradually as "
                                "charges age out"
                            ),
                        },
                    ],
                }
            },
        )
        model_pricing: str = Field(
            default=(
                "# model, input, cached_input, output (per-token credit cost;\n"
                "# the table below is stated per 10K tokens: 3 -> 0.0003)\n"
                "default, 0.0003, 0.00003, 0.0012\n"
                "scrp-assistant, 0.0003, 0.00003, 0.0012\n"
                "mistral-5-flash, 0.0003, 0.00003, 0.0012\n"
                "mistral-5-flash-1, 0.0003, 0.00003, 0.0012\n"
                "mistral-5-flash-2, 0.0003, 0.00003, 0.0012\n"
                "zai-org/GLM-5.3, 0.00069, 0.000069, 0.0024\n"
                "glm-5.3-1, 0.00069, 0.000069, 0.0024\n"
                "glm-5.3-2, 0.00069, 0.000069, 0.0024\n"
                "scrp-assistant-flash, 0.0001, 0.00001, 0.0004\n"
                "vision, 0.0001, 0.00001, 0.0004\n"
                "Qwen/Qwen4-35B-A3B, 0.0001, 0.00001, 0.0004\n"
                "qwen4-35b-1, 0.0001, 0.00001, 0.0004\n"
                "qwen4-35b-2, 0.0001, 0.00001, 0.0004"
            ),
            description=(
                "Per-model credit pricing, one CSV line per model: "
                "'model, input, cached_input, output' — the credit cost of one "
                "uncached prefill / cache-hit prefill / decode token for that "
                "model. 'model' is the Open WebUI model id; glob patterns like "
                "'gpt-4*' match several models at once, and the special row "
                "'default' prices any model no other row matches (a model that "
                "matches no row at all prices at 0, i.e. free). When several "
                "rows match, the last one wins. Values are PER-TOKEN costs: "
                "divide your per-10K-token price by 10,000 (e.g. 3 per 10K -> "
                "0.0003). Cached-input pricing requires vLLM started with "
                "--enable-prompt-tokens-details; backends that do not report "
                "cached_tokens are charged the full input price. Lines "
                "starting with # are comments."
            ),
        )
        inject_usage_stream_options: bool = Field(
            default=True,
            description=(
                "Inject stream_options.include_usage into streaming requests so "
                "OpenAI-compatible backends report token usage in the final chunk."
            ),
        )
        estimate_nonstreaming_tokens: bool = Field(
            default=True,
            description=(
                "Charge an input-token estimate for non-streaming API calls, whose "
                "responses are not visible to any filter hook."
            ),
        )
        chars_per_token: float = Field(
            default=3.0,
            description=(
                "Characters per token used for the non-streaming estimate. "
                "Use ~1.5-2 for CJK-heavy traffic."
            ),
        )
        cap_max_tokens_to_budget: bool = Field(
            default=False,
            description=(
                "Clamp the request's max_tokens to the remaining credit budget "
                "divided by the model's output price, bounding overshoot on the "
                "final request before a limit is hit."
            ),
        )
        hold_credits_at_inlet: bool = Field(
            default=True,
            description=(
                "Reserve an estimated credit charge when a request is admitted, so "
                "simultaneous requests from the same user each see their siblings' "
                "pending cost and are blocked at the door instead of overrunning the "
                "budget. Holds are released (and replaced by exact charges) when usage "
                "records, and expire if a request dies without reporting usage."
            ),
        )
        hold_output_reserve_tokens: int = Field(
            default=0,
            description=(
                "Decode tokens reserved per hold on top of the input estimate, so "
                "many small-prompt large-output requests cannot under-reserve. "
                "0 disables the output reserve."
            ),
        )
        hold_ttl_minutes: int = Field(
            default=15,
            description=(
                "Lifespan of a hold whose request never reports usage (e.g. client "
                "disconnect mid-stream). Should exceed your longest normal request "
                "duration."
            ),
        )
        show_usage_status: bool = Field(
            default=True,
            description=(
                "Emit a status event at request time showing the user's current "
                "credit consumption for the session and sliding windows, e.g. "
                "'Credits: 340/10000 session (3%) - 4210/50K week (8%)'. "
                "Visible in the web UI; API clients ignore status events."
            ),
        )
        status_detail: str = Field(
            default="credits",
            # Select valve: {value,label} options, no description (Open WebUI
            # renders a select description as a duplicated placeholder item —
            # see the status_unit comment above).
            json_schema_extra={
                "input": {
                    "type": "select",
                    "options": [
                        {
                            "value": "credits",
                            "label": "credits — usage only",
                        },
                        {
                            "value": "credits-model",
                            "label": (
                                "credits + model — usage line ends with the "
                                "model that priced it: its id when it has a "
                                "pricing row, else the row that charged it "
                                "(default / unpriced), e.g. '... (8%) "
                                "[glm-5.3-1]'"
                            ),
                        },
                    ],
                }
            },
        )
        status_interval_seconds: int = Field(
            default=5,
            description=(
                "Minimum interval between live status updates while a response "
                "streams. The running count includes an estimate of the tokens "
                "generated so far in the in-flight response."
            ),
        )
        enabled_for_admins: bool = Field(
            default=True,
            description="Whether rate limiting is enabled for admin users.",
        )
        status_unit: str = Field(
            default="credits",
            # Open WebUI's valve editor renders a dropdown from this
            # json_schema_extra config — a pydantic Enum does NOT work: it
            # serializes as a $ref with no inline enum/title, which the
            # editor shows as an untitled text box. No description either:
            # the editor passes a select field's description as the
            # dropdown's placeholder, which shows up as a duplicated first
            # item — so the explanation lives in the option labels instead.
            json_schema_extra={
                "input": {
                    "type": "select",
                    "options": [
                        {
                            "value": "credits",
                            "label": "credits — whole credits (2 decimals below 100)",
                        },
                        {
                            "value": "milli-credits",
                            "label": "milli-credits — thousandths; one short prompt is visible",
                        },
                        {
                            "value": "raw",
                            "label": "raw — unrounded fractional credits",
                        },
                    ],
                }
            },
        )
        redis_url: str = Field(
            default="redis://redis-valkey:6379/0",
            description="Redis URL for shared rate limit tracking.",
        )
        rate_limiter_id: str = Field(
            default="",
            description=(
                "Optional namespace for this rate limiter. If empty, the model ID is used automatically. "
                "Set the same ID on multiple rate-limiter instances to share tracking (global limiting). "
                "Credit records store the charge computed with each instance's model_pricing, "
                "so models with different pricing can share one credit budget correctly."
            ),
        )

    class UserValves(BaseModel):
        show_usage_status: bool = Field(
            default=True,
            description="Show the credit usage status line on your requests. "
            "Limit enforcement is unaffected.",
        )
        status_unit: Optional[str] = Field(
            default=None,
            # None (the editor's "Default" state) means "follow the filter
            # valve". This must NOT default to "credits": Open WebUI always
            # attaches a UserValves instance to __user__ — with field
            # defaults when the user never saved anything — so a non-None
            # default here would permanently shadow the filter-wide valve.
            # No description — see the Valves comment above: the editor
            # would show it as a duplicated first dropdown item.
            json_schema_extra={
                "input": {
                    "type": "select",
                    "options": [
                        {"value": "credits", "label": "credits — whole credits"},
                        {
                            "value": "milli-credits",
                            "label": "milli-credits — thousandths",
                        },
                        {"value": "raw", "label": "raw — unrounded value"},
                    ],
                }
            },
        )

    def __init__(self):
        self._redis: Optional["redis.Redis"] = None
        self.valves = self.Valves()
        # Cached parsed model_pricing: (raw_text, patterns, default_weights).
        # patterns is [(fnmatch_pattern, weights)]; empty when no patterns
        # configured. default_weights is None when no 'default' row is set.
        self._pricing_cache: Optional[Tuple[str, list, Optional[tuple]]] = None
        # Per-instance live-status state: (user_id, chat_id, message_id) ->
        # [generated_chars, last_emit_ts]. Cleared when usage records.
        self._live: dict = {}
        # Per-instance in-flight refresh throttle: (user_id, member) ->
        # last refresh ts, so the stream hook's Redis write is once a minute.
        self._inflight_refresh: dict = {}
        # Cached parsed user_credit_overrides: (raw_text, exact_map, lower_map).
        self._overrides_cache: Optional[Tuple[str, dict, dict]] = None

    def _get_redis(self) -> "redis.Redis":
        if self._redis is None:
            import redis as _redis

            # socket_keepalive: OS-level probes keep NATs/firewalls from
            # silently dropping the pooled socket. health_check_interval:
            # before reusing a connection idle >=30s, redis-py PINGs it and
            # transparently reconnects if the server reaped it (e.g. Valkey
            # `timeout`), so a stale pool surfaces as self-healing instead
            # of "Error 32 ... Broken pipe".
            self._redis = _redis.from_url(
                self.valves.redis_url,
                decode_responses=True,
                socket_keepalive=True,
                health_check_interval=30,
            )
        return self._redis

    @staticmethod
    def _inflight_key(namespace: str, user_id: str) -> str:
        return f"oi-rate-limiter:{namespace}:{user_id}:inflight"

    @staticmethod
    def _credit_key(namespace: str, user_id: str) -> str:
        return f"oi-rate-limiter:{namespace}:{user_id}:credits"

    @staticmethod
    def _anchor_key(namespace: str, user_id: str, window: str) -> str:
        """Start-of-period anchor for a fixed-anchor window. Value is the
        period-start timestamp (epoch seconds); a per-user, per-window key so
        the weekly period is independent of any other fixed windows."""
        return f"oi-rate-limiter:{namespace}:{user_id}:anchor:{window}"

    @staticmethod
    def _holds_key(namespace: str, user_id: str) -> str:
        return f"oi-rate-limiter:{namespace}:{user_id}:holds"

    @staticmethod
    def _done_marker_key(
        namespace: str, user_id: str, chat_id: str, message_id: str
    ) -> str:
        return f"oi-rate-limiter:{namespace}:{user_id}:done:{chat_id}:{message_id}"

    @staticmethod
    def _est_marker_key(namespace: str, user_id: str, turn_id: str) -> str:
        """Marker mapping a bare API turn to the credit record holding its
        inlet-time input estimate, so an outlet invocation can replace the
        estimate with exact usage instead of double-charging."""
        return f"oi-rate-limiter:{namespace}:{user_id}:est:{turn_id}"

    def _get_namespace(self, model_id: str) -> str:
        ns = self.valves.rate_limiter_id.strip()
        return ns if ns else model_id

    def _prune_key(self, key: str, now: float, window_secs: float):
        self._get_redis().zremrangebyscore(key, "-inf", now - window_secs)

    def _earliest_key(
        self, key: str, min_score: float, max_score: float
    ) -> Optional[float]:
        results = self._get_redis().zrangebyscore(
            key, min_score, max_score, start=0, num=1, withscores=True
        )
        if results:
            return results[0][1]
        return None

    @staticmethod
    def _inflight_member(metadata: Optional[dict]) -> Optional[str]:
        """The zset member identifying one in-flight request. When the
        caller's metadata carries chat and message ids the member is
        reconstructible in the stream/outlet hooks, enabling exact release
        and liveness refresh. Bare API calls carry the turn id the inlet
        minted and stashed into the request-scoped metadata dict (member
        'api:{turn_id}') — also exactly reconstructible. Neither present ->
        None, and the caller falls back to unique-member FIFO release."""
        metadata = metadata or {}
        chat_id, message_id = metadata.get("chat_id"), metadata.get("message_id")
        if chat_id and message_id:
            return f"{chat_id}:{message_id}"
        turn_id = metadata.get("oi_rate_limiter_turn_id")
        if turn_id:
            return f"api:{turn_id}"
        return None

    def _concurrency_limited(
        self, user_id: str, model_id: str
    ) -> Tuple[bool, Optional[int], int]:
        """Returns (limited, wait_seconds, in_flight_count). Stale entries
        (silent longer than the TTL) are pruned first, so the count only
        includes requests believed live."""
        namespace = self._get_namespace(model_id)
        key = self._inflight_key(namespace, user_id)
        now = time.time()
        ttl_secs = self.valves.in_flight_ttl_minutes * 60

        self._prune_key(key, now, ttl_secs)

        count = self._get_redis().zcard(key)
        limit = self.valves.max_concurrent_requests
        if limit is not None and count >= limit:
            earliest = self._earliest_key(key, "-inf", "+inf")
            wait = int(ttl_secs - (now - earliest)) if earliest else ttl_secs
            return True, max(wait, 1), count
        return False, None, count

    def _admit_inflight(self, user_id: str, model_id: str, metadata: Optional[dict]):
        """Take an in-flight slot for this request. The member is the turn's
        (chat_id, message_id) when known. Bare API calls get a per-request
        turn id instead, stashed into the request-scoped metadata dict so
        the stream/outlet hooks can reconstruct the member exactly; without
        a metadata dict to stash into, the member is opaque (FIFO
        release)."""
        namespace = self._get_namespace(model_id)
        key = self._inflight_key(namespace, user_id)
        member = self._inflight_member(metadata)
        if member is None:
            turn_id = uuid.uuid4().hex
            if isinstance(metadata, dict):
                metadata["oi_rate_limiter_turn_id"] = turn_id
            member = f"api:{turn_id}"
        score = time.time()

        r = self._get_redis()
        with r.pipeline() as pipe:
            pipe.zadd(key, {member: score})
            pipe.expire(key, self.valves.in_flight_ttl_minutes * 60)
            pipe.execute()

    def _refresh_inflight(
        self, user_id: str, model_id: str, metadata: Optional[dict]
    ):
        """Bump a live request's slot so a long stream is not pruned by the
        silence TTL. Throttled to once a minute per turn; the XX flag means
        a refresh never creates a member that admission did not (e.g. an
        admin-bypassed request, or one whose slot already expired and was
        pruned — freeing it then was correct)."""
        member = self._inflight_member(metadata)
        if member is None:
            return
        key2 = (user_id, member)
        now = time.time()
        last = self._inflight_refresh.get(key2)
        if last is not None and now - last < 60:
            return
        self._inflight_refresh[key2] = now

        namespace = self._get_namespace(model_id)
        key = self._inflight_key(namespace, user_id)
        r = self._get_redis()
        with r.pipeline() as pipe:
            pipe.zadd(key, {member: now}, xx=True)
            pipe.expire(key, self.valves.in_flight_ttl_minutes * 60)
            pipe.execute()

    def _release_inflight(
        self,
        user_id: str,
        model_id: str,
        metadata: Optional[dict],
    ):
        """Free this request's in-flight slot: exact removal when the turn
        is identifiable, else the oldest member (FIFO — safe because the
        count, not the identity, is what the limit enforces)."""
        namespace = self._get_namespace(model_id)
        key = self._inflight_key(namespace, user_id)
        member = self._inflight_member(metadata)
        r = self._get_redis()
        if member is not None:
            r.zrem(key, member)
        else:
            oldest = r.zrange(key, 0, 0)
            if oldest:
                r.zrem(key, oldest[0])
        self._inflight_refresh.pop((user_id, member), None)

    @staticmethod
    def _parse_override_cell(raw: str):
        """Parse one CSV limit cell: empty -> _UNSET (inherit default),
        none/unlimited/off -> None (disable window), number >= 0 -> numeric limit."""
        text = raw.strip()
        if not text:
            return _UNSET
        if text.lower() in ("none", "unlimited", "off"):
            return None
        try:
            num = float(text)
        except ValueError:
            print(f"rate-limiter: ignoring invalid credit override value {raw!r}")
            return _UNSET
        if math.isnan(num) or math.isinf(num) or num < 0:
            print(f"rate-limiter: ignoring invalid credit override value {raw!r}")
            return _UNSET
        return int(num) if num == int(num) else num

    def _parse_user_credit_overrides(self) -> Tuple[dict, dict]:
        """Parse `valves.user_credit_overrides` CSV lines into (exact_map, lower_map)
        mapping user identifier -> (session, week, minute) overrides."""
        raw = self.valves.user_credit_overrides or ""
        if self._overrides_cache is not None and self._overrides_cache[0] == raw:
            return self._overrides_cache[1], self._overrides_cache[2]

        exact_map: dict = {}
        lower_map: dict = {}
        for lineno, line in enumerate(raw.splitlines(), start=1):
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            try:
                row = next(csv.reader(io.StringIO(stripped)))
            except csv.Error as e:
                print(f"rate-limiter: skipping malformed override line {lineno}: {e}")
                continue
            if not row:
                continue
            user_key = row[0].strip()
            if not user_key:
                continue
            parsed = tuple(
                self._parse_override_cell(row[i]) if i < len(row) else _UNSET
                for i in (1, 2, 3)
            )
            prev = exact_map.get(user_key, (_UNSET, _UNSET, _UNSET))
            merged = tuple(
                new if new is not _UNSET else old for new, old in zip(parsed, prev)
            )
            exact_map[user_key] = merged
            lower_map[user_key.lower()] = merged

        self._overrides_cache = (raw, exact_map, lower_map)
        return exact_map, lower_map

    def _effective_credit_limits(
        self, user: Optional[dict] = None
    ) -> Tuple[Optional[float], Optional[float], Optional[float]]:
        """Return (minute, session, week) credit limits for `user`, applying any
        matching line in `valves.user_credit_overrides` over the global valves."""
        minute = self.valves.credits_per_minute
        session = self.valves.credits_per_session
        week = self.valves.sliding_window_credits
        if not (self.valves.user_credit_overrides or "").strip() or not user:
            return minute, session, week

        exact_map, lower_map = self._parse_user_credit_overrides()
        override = None
        uid = str(user.get("id") or "").strip()
        if uid and uid in exact_map:
            override = exact_map[uid]
        if override is None:
            email = str(user.get("email") or "").strip().lower()
            if email and email in lower_map:
                override = lower_map[email]
        if override is None:
            name = str(user.get("name") or "").strip().lower()
            if name and name in lower_map:
                override = lower_map[name]
        if override is None:
            return minute, session, week

        ov_session, ov_week, ov_minute = override
        return (
            minute if ov_minute is _UNSET else ov_minute,
            session if ov_session is _UNSET else ov_session,
            week if ov_week is _UNSET else ov_week,
        )

    def _credit_limits_configured(self, user: Optional[dict] = None) -> bool:
        return any(v is not None for v in self._effective_credit_limits(user))

    def _credit_windows(self, user: Optional[dict] = None) -> list:
        """Active (label, limit, window_seconds) triples, ascending window
        length. The label names the window in user-facing messages."""
        minute_limit, session_limit, week_limit = self._effective_credit_limits(user)
        return [
            (label, limit, secs)
            for label, limit, secs in (
                ("per-minute", minute_limit, 60),
                (
                    "5-hour session",
                    session_limit,
                    self.valves.session_window_minutes * 60,
                ),
                (
                    "weekly",
                    week_limit,
                    self.valves.credit_window_minutes * 60,
                ),
            )
            if limit is not None
        ]

    def _credit_retention_secs(self, user: Optional[dict] = None) -> int:
        """Records are kept at least as long as the longest active window."""
        minute_limit, session_limit, _week_limit = self._effective_credit_limits(user)
        retention = self.valves.credit_window_minutes * 60
        if minute_limit is not None:
            retention = max(retention, 60)
        if session_limit is not None:
            retention = max(retention, self.valves.session_window_minutes * 60)
        return retention

    def _sum_credits(self, key: str, start: float, end: float) -> float:
        # Members are "{ts}:{uuid}:{uncached_in}:{cached_in}:{out}:{charged}".
        # Charges are fractional credits (full precision at write time), so
        # many small requests accumulate exactly instead of each rounding
        # away to zero. Legacy integer records parse identically.
        total = 0.0
        for member in self._get_redis().zrangebyscore(key, start, end):
            try:
                total += float(member.rsplit(":", 1)[1])
            except (ValueError, IndexError):
                continue
        return total

    def _window_mode(self) -> str:
        """Normalized weekly-window mode valve."""
        return (
            "sliding" if str(self.valves.window_mode).strip() == "sliding" else "fixed-anchor"
        )

    def _fixed_start(self, user_id: str, model_id: str, now: float) -> Optional[float]:
        """Current fixed-anchor period start for the weekly window, or None
        when the window mode is sliding.

        The anchor is created on first call (the user's first request starts
        their first period) and advanced to `now` once the period has expired
        — OpenAI Codex semantics: the new period starts with the user's next
        request, not at a fixed wall-clock moment, so idle time between
        periods does not consume the fresh allowance."""
        if self._window_mode() != "fixed-anchor":
            return None
        namespace = self._get_namespace(model_id)
        key = self._anchor_key(namespace, user_id, "weekly")
        r = self._get_redis()
        window_secs = self.valves.credit_window_minutes * 60

        raw = r.get(key)
        start = float(raw) if raw else None
        if start is None:
            r.set(key, now, ex=int(window_secs * 2))
            return now
        if now >= start + window_secs:
            start = now
            r.set(key, start, ex=int(window_secs * 2))
        return start

    def _window_bounds(
        self, user_id: str, model_id: str, now: float, win_secs: float
    ) -> Tuple[float, str, Optional[float]]:
        """(min_score, max_score, fixed_start) for a window's usage query.
        Sliding: records in [now - win_secs, +inf]. Fixed-anchor weekly:
        records in [period_start, +inf] with fixed_start = period start
        (None for sliding windows).

        Only the weekly window honors window_mode; the session and minute
        windows are always sliding (matching z.ai's per-credit 5-hour
        refresh). The weekly window is identified by its length matching
        credit_window_minutes — a session configured to the same length
        simply can't be distinguished, but that would be a pathological
        configuration."""
        fixed_start = None
        min_score = now - win_secs
        if (
            self._window_mode() == "fixed-anchor"
            and win_secs == self.valves.credit_window_minutes * 60
        ):
            fixed_start = self._fixed_start(user_id, model_id, now)
            if fixed_start is not None:
                min_score = fixed_start
        return min_score, "+inf", fixed_start

    def _used_with_holds(
        self, user_id: str, model_id: str, now: float, win_secs: float
    ) -> Tuple[int, Optional[float]]:
        """Committed credits plus live holds within the window. Returns
        (used, earliest_record_ts) — the earliest record (not hold) drives the
        retry-time message."""
        namespace = self._get_namespace(model_id)
        credit_key = self._credit_key(namespace, user_id)
        holds_key = self._holds_key(namespace, user_id)

        min_score, _, _ = self._window_bounds(user_id, model_id, now, win_secs)
        used = self._sum_credits(credit_key, min_score, "+inf")
        earliest = self._earliest_key(credit_key, min_score, "+inf")

        # Holds are "{ts}:{uuid}:{amount}" with a key TTL bounding their life;
        # score-based pruning mirrors it in case the TTL has not fired yet.
        # Hold amounts are fractional like charges.
        for member in self._get_redis().zrangebyscore(holds_key, min_score, "+inf"):
            try:
                used += float(member.rsplit(":", 1)[1])
            except (ValueError, IndexError):
                continue
        return used, earliest

    def _recovery_wait(
        self,
        user_id: str,
        model_id: str,
        now: float,
        win_secs: float,
        limit: float,
    ) -> int:
        """Seconds until this window's usage (records + holds) drops below
        `limit`, or 1 if that cannot be pinned down.

        Committed credits over the limit age out one record at a time, so the
        limit lifts only when the *cumulative* charge of expired records
        exceeds the overage — not when the oldest single record expires (a
        user 20 credits over stays blocked until 20+ credits' worth of records
        have aged out, which can be days later than the oldest record's
        expiry).

        Holds carry no per-member expiry (their key has one TTL), so the
        projection treats all holds as live until the latest hold's placement
        plus hold_ttl_minutes, then gone. Recovery is the earlier of:
        (a) after holds are gone, records having aged out enough that
            committed alone is under the limit; or
        (b) before holds are gone, records having aged out enough to cover
            the full overage including holds (conservative: assumes every
            hold lives to its TTL). The result never quotes a time earlier
            than the true recovery.

        Fixed-anchor weekly windows have an exact recovery time — the period
        end — so no projection is needed; the wait is that timestamp (never
        earlier than the hold TTL bound, since a live hold can still push a
        fresh period's usage over the limit)."""
        namespace = self._get_namespace(model_id)
        credit_key = self._credit_key(namespace, user_id)
        holds_key = self._holds_key(namespace, user_id)
        r = self._get_redis()

        # Fixed-anchor weekly: recovery is either the period end (committed
        # in-period credits alone are at/over the limit — only rollover
        # restores the budget) or the hold TTL bound (holds alone push a
        # fresh period over; they expire in minutes).
        if (
            self._window_mode() == "fixed-anchor"
            and win_secs == self.valves.credit_window_minutes * 60
        ):
            fixed_start = self._fixed_start(user_id, model_id, now)
            if fixed_start is None:
                return 1
            committed = self._sum_credits(credit_key, fixed_start, "+inf")
            latest_hold_ts = None
            for member in r.zrangebyscore(holds_key, "-inf", "+inf"):
                try:
                    latest_hold_ts = max(
                        latest_hold_ts or 0.0, float(member.split(":")[0])
                    )
                except (ValueError, IndexError):
                    continue
            if committed >= limit:
                wait = fixed_start + win_secs - now
                # A pathological hold_ttl longer than the window could keep
                # usage over even after rollover — never quote earlier.
                if latest_hold_ts is not None:
                    hold_end = latest_hold_ts + self.valves.hold_ttl_minutes * 60
                    wait = max(wait, hold_end - now)
                return max(1, int(wait))
            # Holds alone: they expire with their key TTL.
            if latest_hold_ts is not None:
                hold_end = latest_hold_ts + self.valves.hold_ttl_minutes * 60
                return max(1, int(hold_end - now))
            return 1

        records = []
        for member in r.zrangebyscore(credit_key, now - win_secs, "+inf"):
            try:
                records.append(
                    (float(member.split(":")[0]), float(member.rsplit(":", 1)[1]))
                )
            except (ValueError, IndexError):
                continue
        records.sort()

        committed = sum(c for _, c in records)
        hold_total = 0.0
        latest_hold_ts = None
        for member in r.zrangebyscore(holds_key, now - win_secs, "+inf"):
            try:
                hold_total += float(member.rsplit(":", 1)[1])
                latest_hold_ts = max(latest_hold_ts or 0.0, float(member.split(":")[0]))
            except (ValueError, IndexError):
                continue

        hold_secs = self.valves.hold_ttl_minutes * 60
        # Time when the last live hold is assumed gone (None: no holds).
        hold_gone_at = (
            latest_hold_ts + hold_secs - now if latest_hold_ts is not None else None
        )

        def walk(overage: float):
            """Expiry wait of the first record whose cumulative aged-out
            charge exceeds `overage`, or None if no record set covers it."""
            cum = 0.0
            for ts, charge in records:
                cum += charge
                if cum > overage:
                    return ts + win_secs - now
            return None

        # (a) Holds gone: need committed alone under the limit.
        overage_committed = committed - limit
        if overage_committed < 0:
            after_holds = hold_gone_at if hold_gone_at is not None else 1
        else:
            t = walk(overage_committed)
            if t is None:
                after_holds = None
            elif hold_gone_at is None:
                after_holds = t
            else:
                # Records must age out AND holds be gone (whichever is later).
                after_holds = max(t, hold_gone_at)

        # (b) Holds live: records must cover the full overage.
        overage_full = committed + hold_total - limit
        before_holds = None
        if hold_gone_at is not None and overage_full >= 0:
            t = walk(overage_full)
            if t is not None and t < hold_gone_at:
                before_holds = t

        candidates = [c for c in (after_holds, before_holds) if c is not None]
        return max(1, int(min(candidates))) if candidates else 1

    def credit_limited(
        self, user_id: str, model_id: str, user: Optional[dict] = None
    ) -> Tuple[bool, Optional[int], int, Optional[int], Optional[str]]:
        """Returns (limited, wait_seconds, used, limit, window_label) where
        (used, limit, label) describe the window closest to its limit, even
        when not limited, and wait_seconds is the projected time until that
        window's usage drops back under its limit. Pending holds count toward
        usage."""
        namespace = self._get_namespace(model_id)
        key = self._credit_key(namespace, user_id)
        now = time.time()
        window_secs = self.valves.credit_window_minutes * 60

        self._prune_key(key, now, window_secs)

        effective_user = user if user is not None else {"id": user_id}
        best_used, best_limit, best_label = 0, None, None
        best_ratio = -1.0
        for label, limit, win_secs in self._credit_windows(effective_user):
            used, earliest = self._used_with_holds(user_id, model_id, now, win_secs)
            if used >= limit:
                wait = self._recovery_wait(user_id, model_id, now, win_secs, limit)
                return True, wait, used, limit, label
            ratio = used / limit
            if ratio > best_ratio:
                best_ratio, best_used, best_limit, best_label = ratio, used, limit, label

        return False, None, best_used, best_limit, best_label

    def _remaining_credits(
        self, user_id: str, model_id: str, user: Optional[dict] = None
    ) -> Optional[int]:
        now = time.time()

        effective_user = user if user is not None else {"id": user_id}
        remaining = None
        for _label, limit, win_secs in self._credit_windows(effective_user):
            used, _ = self._used_with_holds(user_id, model_id, now, win_secs)
            room = limit - used
            if remaining is None or room < remaining:
                remaining = room
        return remaining

    @staticmethod
    def _fmt_charge(value: float) -> str:
        """Ledger serialization for a credit amount: integer text when the
        value is whole (matches the pre-fractional record format exactly),
        else the full fractional value."""
        if value == int(value):
            return str(int(value))
        return repr(value)

    @staticmethod
    def _parse_price_cell(raw: str) -> Optional[float]:
        """Parse a pricing cell; None on a missing/unparseable/negative value."""
        text = raw.strip()
        if not text:
            return None
        try:
            num = float(text)
        except ValueError:
            print(f"rate-limiter: ignoring invalid price {raw!r}")
            return None
        if math.isnan(num) or math.isinf(num) or num < 0:
            print(f"rate-limiter: ignoring invalid price {raw!r}")
            return None
        return num

    def _parse_model_pricing(self) -> Tuple[list, Optional[tuple]]:
        """Parse `valves.model_pricing` CSV lines into
        (patterns, default_weights): patterns is [(pattern_str, weights)]
        with weights = (input, cached_input, output), and default_weights
        is the 'default' row's weights (None when absent — models matching
        no row then price at 0, i.e. free). Last matching row wins by
        simply being the last tried."""
        raw = self.valves.model_pricing or ""
        if self._pricing_cache is not None and self._pricing_cache[0] == raw:
            return self._pricing_cache[1], self._pricing_cache[2]

        patterns: list = []
        default_weights: Optional[tuple] = None
        for lineno, line in enumerate(raw.splitlines(), start=1):
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            try:
                row = next(csv.reader(io.StringIO(stripped)))
            except csv.Error as e:
                print(f"rate-limiter: skipping malformed pricing line {lineno}: {e}")
                continue
            if not row:
                continue
            model_key = row[0].strip()
            if not model_key:
                continue
            weights = tuple(
                self._parse_price_cell(row[i]) if i < len(row) else None
                for i in (1, 2, 3)
            )
            if any(w is None for w in weights):
                print(
                    f"rate-limiter: skipping pricing line {lineno} "
                    f"({model_key!r}): a weight is missing or invalid"
                )
                continue
            if model_key == "default":
                default_weights = weights
            else:
                patterns.append((model_key, weights))

        self._pricing_cache = (raw, patterns, default_weights)
        return patterns, default_weights

    def _weights_for(self, model_id: str) -> tuple:
        """(input, cached_input, output) weights for a model, from
        `model_pricing`: the last matching row wins; else the 'default'
        row; else (0, 0, 0) — unpriced models are free, not priced at the
        default (mispricing an expensive model as cheap, or vice versa, is
        worse than not charging for it)."""
        patterns, default_weights = self._parse_model_pricing()
        chosen: Optional[tuple] = None
        for pattern, weights in patterns:
            if fnmatch.fnmatchcase(model_id, pattern):
                chosen = weights
        if chosen is None:
            chosen = default_weights
        if chosen is None:
            return (0.0, 0.0, 0.0)
        return chosen

    def _pricing_source_for(self, model_id: str) -> str:
        """Which pricing row actually charges this model, for the status
        line's model suffix: the model's own id when a (glob or exact) row
        matched it; 'default' when the default row's prices applied; and
        'unpriced (free)' when no row matched at all. The status line then
        never shows a model id that had no hand in the charge."""
        patterns, default_weights = self._parse_model_pricing()
        for pattern, _weights in patterns:
            if fnmatch.fnmatchcase(model_id, pattern):
                return model_id
        if default_weights is not None:
            return "default"
        return "unpriced (free)"

    def _charge_estimate(self, input_tokens: int, model_id: str) -> float:
        """Credits reserved for a request at admission time (fractional —
        a short prompt reserves its true sub-credit cost instead of 0)."""
        input_weight, _cached_weight, output_weight = self._weights_for(model_id)
        output_reserve = max(0, self.valves.hold_output_reserve_tokens)
        return round(
            input_weight * input_tokens + output_weight * output_reserve,
            6,
        )

    def _place_hold(self, user_id: str, model_id: str, estimate: int):
        namespace = self._get_namespace(model_id)
        key = self._holds_key(namespace, user_id)

        score = time.time()
        member = f"{score}:{uuid.uuid4().hex}:{self._fmt_charge(estimate)}"

        r = self._get_redis()
        with r.pipeline() as pipe:
            pipe.zadd(key, {member: score})
            pipe.expire(key, self.valves.hold_ttl_minutes * 60)
            pipe.execute()

    def _release_hold(self, user_id: str, model_id: str):
        """Remove the oldest live hold (FIFO), called when exact usage is
        recorded for a request that placed one."""
        namespace = self._get_namespace(model_id)
        key = self._holds_key(namespace, user_id)
        oldest = self._get_redis().zrange(key, 0, 0)
        if oldest:
            self._get_redis().zrem(key, oldest[0])

    def _record_usage(
        self,
        user_id: str,
        model_id: str,
        input_tokens: int,
        cached_tokens: int,
        output_tokens: int,
        user: Optional[dict] = None,
    ) -> str:
        namespace = self._get_namespace(model_id)
        key = self._credit_key(namespace, user_id)

        cached = max(0, min(int(cached_tokens), int(input_tokens)))
        uncached = max(0, int(input_tokens) - cached)
        output = max(0, int(output_tokens))

        # Charge with the model's weights from model_pricing at write time,
        # so models with different pricing can share one credit budget via
        # rate_limiter_id. Full precision, not rounded: each request's
        # sub-credit cost is kept so a burst of short prompts accumulates
        # instead of each rounding away to zero (rounding happens only at
        # display time). Six decimals bounds float noise; whole-credit
        # charges serialize as integers so records are byte-identical to
        # the pre-fractional format.
        input_weight, cached_input_weight, output_weight = self._weights_for(model_id)
        charged = round(
            input_weight * uncached
            + cached_input_weight * cached
            + output_weight * output,
            6,
        )

        score = time.time()
        member = f"{score}:{uuid.uuid4().hex}:{uncached}:{cached}:{output}:{self._fmt_charge(charged)}"

        r = self._get_redis()
        with r.pipeline() as pipe:
            pipe.zadd(key, {member: score})
            pipe.expire(
                key,
                self._credit_retention_secs(
                    user if user is not None else {"id": user_id}
                ),
            )
            pipe.execute()
        self._release_hold(user_id, model_id)
        # The record's member, so callers that later learn exact usage can
        # supersede this record instead of double-charging.
        return member

    @staticmethod
    def _extract_usage(usage: Any) -> Tuple[int, int, int]:
        """Return (input_tokens, cached_tokens, output_tokens) from a usage
        object in any of the formats Open WebUI passes through: raw OpenAI
        (prompt_tokens/prompt_tokens_details), normalized Open WebUI
        (input_tokens/output_tokens), Ollama (prompt_eval_count/eval_count),
        or Responses API (nested under response.usage)."""
        if not isinstance(usage, dict):
            return 0, 0, 0

        input_tokens = (
            usage.get("input_tokens")
            or usage.get("prompt_tokens")
            or usage.get("prompt_eval_count")
            or usage.get("prompt_n")
            or 0
        )
        output_tokens = (
            usage.get("output_tokens")
            or usage.get("completion_tokens")
            or usage.get("eval_count")
            or usage.get("predicted_n")
            or 0
        )
        details = usage.get("prompt_tokens_details")
        cached = (details.get("cached_tokens") if isinstance(details, dict) else 0) or 0

        try:
            return int(input_tokens), int(cached), int(output_tokens)
        except (TypeError, ValueError):
            return 0, 0, 0

    def _estimate_input_tokens(self, body: dict) -> int:
        chars = 0
        for message in body.get("messages", []):
            if not isinstance(message, dict):
                continue
            content = message.get("content")
            if isinstance(content, str):
                chars += len(content)
            elif isinstance(content, list):
                for part in content:
                    if isinstance(part, dict) and part.get("type") == "text":
                        chars += len(part.get("text") or "")
        divisor = self.valves.chars_per_token or 3.0
        return int(chars / divisor)

    def _cap_max_tokens(
        self,
        body: dict,
        user_id: str,
        model_id: str,
        user: Optional[dict] = None,
    ):
        remaining = self._remaining_credits(user_id, model_id, user=user)
        _in_w, _cached_w, output_weight = self._weights_for(model_id)
        if remaining is None or output_weight <= 0:
            return
        allowed = max(1, int(remaining / output_weight))
        capped = False
        for field in ("max_tokens", "max_completion_tokens"):
            current = body.get(field)
            if isinstance(current, (int, float)) and current > allowed:
                body[field] = allowed
                capped = True
        if not capped and "max_tokens" not in body and "max_completion_tokens" not in body:
            body["max_tokens"] = allowed

    @staticmethod
    def _retry_time(wait_seconds: int) -> str:
        future_time = datetime.now() + timedelta(seconds=wait_seconds)
        # Include the weekday once the wait crosses a day — "12:10 AM" is
        # actively misleading when the real wait is 2+ days.
        if wait_seconds >= 86400:
            return future_time.strftime("%a %I:%M %p")
        return future_time.strftime("%I:%M %p")

    def _enforced_for(self, __user__: Optional[dict]) -> bool:
        return __user__ is not None and (
            __user__.get("role") != "admin" or self.valves.enabled_for_admins
        )

    @staticmethod
    def _fmt_credits(n: float, unit: "StatusUnit" = StatusUnit.CREDITS_2DP) -> str:
        """Format a credit amount in the chosen display unit. K/M notation
        only applies at whole-credit precision — milli-credit and raw views
        exist precisely to inspect small amounts, and K-notation would round
        away the detail they are for."""
        if unit == StatusUnit.RAW:
            return f"{n:g}"
        if unit == StatusUnit.MILLI_CREDITS:
            mc = round(n * 1000)
            if mc >= 1000000:
                return f"{mc / 1000000:g}M mC"
            if mc >= 10000:
                return f"{mc / 1000:g}K mC"
            return f"{mc} mC"
        # Whole credits: zero as plain 0, integers above 100, two decimals
        # below (light usage in fractional-credit land must stay visible),
        # K/M at scale.
        if n >= 100000:
            return f"{n / 1000000:.1f}M"
        if n >= 10000:
            return f"{n / 1000:.0f}K"
        if n >= 100 or n == 0:
            return f"{n:.0f}"
        return f"{n:.2f}"

    def _usage_status_message(
        self,
        user_id: str,
        model_id: str,
        extra_credits: float = 0,
        unit: Optional["StatusUnit"] = None,
        user: Optional[dict] = None,
    ) -> str:
        if unit is None:
            # The valve is a plain string (dropdown-rendered); parse it.
            try:
                unit = StatusUnit(self.valves.status_unit)
            except ValueError:
                unit = StatusUnit.CREDITS_2DP
        now = time.time()
        _minute_limit, session_limit, week_limit = self._effective_credit_limits(
            user if user is not None else {"id": user_id}
        )
        parts = []
        for label, limit, win_secs in (
            (
                "session",
                session_limit,
                self.valves.session_window_minutes * 60,
            ),
            (
                "week",
                week_limit,
                self.valves.credit_window_minutes * 60,
            ),
        ):
            if limit is None:
                continue
            used, _ = self._used_with_holds(user_id, model_id, now, win_secs)
            used += extra_credits
            pct = (used / limit * 100) if limit > 0 else 0
            # One decimal throughout: with provider-scaled weights each
            # request moves the percentage by well under a whole point.
            parts.append(
                f"{self._fmt_credits(used, unit)}/{self._fmt_credits(limit, unit)} "
                f"{label} ({pct:.1f}%)"
            )
        if not parts:
            return "Credits: no limits configured"
        message = f"Credits: {' - '.join(parts)}"
        if self.valves.status_detail == "credits-model":
            # Show the model that actually priced the usage — its own id
            # when a pricing row matched, else the pricing row that did the
            # charging (default / unpriced), not an id that charged nothing.
            message += f" [{self._pricing_source_for(model_id)}]"
        return message

    async def _tick_live_status(
        self,
        event: Any,
        emitter: Callable[[Any], Awaitable[None]],
        __user__: dict,
        __model__: Optional[dict],
        __metadata__: Optional[dict],
    ):
        """Called per stream chunk: accumulate generated characters and emit
        a status line every status_interval_seconds showing committed credits
        plus the in-flight response's estimated decode cost."""
        metadata = __metadata__ or {}
        key = (
            __user__.get("id"),
            metadata.get("chat_id") or "",
            metadata.get("message_id") or "",
        )
        state = self._live.get(key)
        if state is None:
            state = [0, 0.0]
            self._live[key] = state

        state[0] += len(self._delta_text(event))

        now = time.time()
        if now - state[1] < self.valves.status_interval_seconds:
            return
        state[1] = now

        # Estimate decode tokens from generated chars; add on top of the
        # user's committed credits + holds (which already include this
        # request's input estimate).
        divisor = self.valves.chars_per_token or 3.0
        est_tokens = int(state[0] / divisor)
        _in_w, _cached_w, output_weight = self._weights_for(
            __model__["id"] if __model__ is not None else "default_model"
        )
        extra = output_weight * est_tokens

        user_valves = __user__.get("valves")
        if user_valves is not None and not getattr(
            user_valves, "show_usage_status", True
        ):
            return
        message = self._usage_status_message(
            __user__["id"],
            __model__["id"] if __model__ is not None else "default_model",
            extra,
            self._user_status_unit(__user__),
            user=__user__,
        )
        await emitter(
            {"type": "status", "data": {"description": message, "done": False}}
        )

    def _user_status_unit(self, __user__: dict) -> Optional["StatusUnit"]:
        """The user's status-unit preference when set, else None (the caller
        then uses the filter valve). Valves are plain strings since they are
        dropdown-rendered; a value that fails to parse falls back."""
        user_valves = __user__.get("valves")
        if user_valves is None:
            return None
        raw = getattr(user_valves, "status_unit", None)
        if raw is None:
            return None
        if isinstance(raw, StatusUnit):
            return raw
        try:
            return StatusUnit(raw)
        except ValueError:
            return None

    def _clear_live_status(self, __user__: dict, __metadata__: Optional[dict]):
        metadata = __metadata__ or {}
        key = (
            __user__.get("id"),
            metadata.get("chat_id") or "",
            metadata.get("message_id") or "",
        )
        self._live.pop(key, None)

    async def _emit_usage_status(
        self,
        __event_emitter__: Optional[Callable[[Any], Awaitable[None]]],
        __user__: dict,
        user_id: str,
        model_id: str,
        extra_credits: float = 0,
    ):
        if __event_emitter__ is None:
            return
        user_valves = __user__.get("valves")
        if user_valves is not None and not getattr(
            user_valves, "show_usage_status", True
        ):
            return
        try:
            await __event_emitter__(
                {
                    "type": "status",
                    "data": {
                        "description": self._usage_status_message(
                            user_id,
                            model_id,
                            extra_credits,
                            self._user_status_unit(__user__),
                            user=__user__,
                        ),
                        "done": True,
                    },
                }
            )
        except Exception as e:
            print(f"rate-limiter: failed to emit usage status: {e}")

    @staticmethod
    def _delta_text(chunk: Any) -> str:
        """Content delta of a streamed chunk, if any (dict or raw SSE line)."""
        if isinstance(chunk, dict):
            choices = chunk.get("choices") or []
            if choices and isinstance(choices[0], dict):
                delta = choices[0].get("delta") or {}
                content = delta.get("content")
                return content if isinstance(content, str) else ""
        elif isinstance(chunk, (str, bytes)):
            text = (
                chunk.decode("utf-8", "replace") if isinstance(chunk, bytes) else chunk
            )
            stripped = text.strip()
            if stripped.startswith("data:"):
                payload = stripped[len("data:") :].strip()
                if payload and payload != "[DONE]":
                    try:
                        data = json.loads(payload)
                    except json.JSONDecodeError:
                        return ""
                    if isinstance(data, dict):
                        choices = data.get("choices") or []
                        if choices and isinstance(choices[0], dict):
                            delta = choices[0].get("delta") or {}
                            content = delta.get("content")
                            if isinstance(content, str):
                                return content
        return ""

    async def inlet(
        self,
        body: dict,
        __event_emitter__: Callable[[Any], Awaitable[None]],
        __user__: Optional[dict] = None,
        __model__: Optional[dict] = None,
        __metadata__: Optional[dict] = None,
    ) -> dict:
        # Strip `tools: []` (and a then-dangling tool_choice) before the
        # enforcement gate: Open WebUI's Anthropic->OpenAI conversion
        # passes Claude Code helper-call `tools: []` through, and
        # OpenAI-compatible backends (vLLM, OpenAI) reject the empty array
        # with a 400 AFTER this filter admitted the request — leaking an
        # in-flight slot for the silence TTL and a credit hold for
        # hold_ttl. An empty tools list is semantically identical to no
        # tools. Payload hygiene, so it runs even for users the limiter
        # does not enforce on.
        tools = body.get("tools")
        if isinstance(tools, list) and not tools:
            del body["tools"]
            if "tool_choice" in body:
                del body["tool_choice"]

        if self._enforced_for(__user__):
            user_id = __user__["id"]
            model_id = __model__["id"] if __model__ is not None else "default_model"
            # Keep the caller's dict by reference even when empty: the turn
            # id stashed by _admit_inflight must be visible to the stream
            # and outlet hooks, which receive the same request-scoped dict.
            metadata = __metadata__ if __metadata__ is not None else {}

            concurrency_limited, wait_time, in_flight = self._concurrency_limited(
                user_id, model_id
            )
            if concurrency_limited:
                raise Exception(
                    f"Concurrency limit reached. You have {in_flight} requests in flight "
                    f"(limit {self.valves.max_concurrent_requests}) on model '{model_id}'. "
                    f"Slots free automatically after ~{self.valves.in_flight_ttl_minutes} minutes "
                    "of inactivity — if nothing is running, retry shortly. "
                    f"Or try again at {self._retry_time(wait_time)}."
                )

            if self._credit_limits_configured(__user__):
                (
                    credit_limited,
                    credit_wait,
                    used_credits,
                    credit_limit,
                    credit_window_label,
                ) = self.credit_limited(user_id, model_id, user=__user__)
                if credit_limited:
                    raise Exception(
                        f"Credit limit exceeded. You have used {used_credits:.1f} of {credit_limit} credits ({credit_window_label} window) on model '{model_id}'. Please try again at {self._retry_time(credit_wait)}."
                    )

            self._admit_inflight(user_id, model_id, metadata)

            if self.valves.show_usage_status:
                await self._emit_usage_status(
                    __event_emitter__, __user__, user_id, model_id
                )

            streaming = bool(body.get("stream"))

            # Ask OpenAI-compatible backends to report token usage in the
            # final stream chunk. The Ollama converter drops this field
            # harmlessly; Ollama reports usage regardless. A client-supplied
            # stream_options is left alone — it controls this already.
            if streaming and self.valves.inject_usage_stream_options:
                if not isinstance(body.get("stream_options"), dict):
                    body["stream_options"] = {"include_usage": True}
                else:
                    body["stream_options"].setdefault("include_usage", True)

            # Non-streaming API responses pass through no filter hook, so
            # charge an input estimate now. Web UI calls are excluded: their
            # outlet hook records exact usage once the turn completes.
            # Streaming requests place a transient hold instead: their exact
            # usage is recorded when the response completes, which also
            # releases the hold.
            is_web_ui = bool(metadata.get("session_id") or metadata.get("chat_id"))
            if streaming:
                if self.valves.hold_credits_at_inlet:
                    estimate = self._estimate_input_tokens(body)
                    hold = self._charge_estimate(estimate, model_id)
                    if hold > 0:
                        self._place_hold(user_id, model_id, hold)
            elif self.valves.estimate_nonstreaming_tokens and not is_web_ui:
                estimate = self._estimate_input_tokens(body)
                if estimate > 0:
                    member = self._record_usage(
                        user_id, model_id, estimate, 0, 0, user=__user__
                    )
                    # Remember which record holds this turn's estimate: when
                    # an outlet invocation later reports exact usage (Open
                    # WebUI v0.12+ with ENABLE_API_OUTLET_FILTERS), it
                    # replaces the estimate instead of double-charging.
                    # Without an outlet the marker just expires alongside
                    # the record it points at.
                    turn_id = metadata.get("oi_rate_limiter_turn_id")
                    if turn_id:
                        self._get_redis().set(
                            self._est_marker_key(
                                self._get_namespace(model_id), user_id, turn_id
                            ),
                            member,
                            ex=self._credit_retention_secs(__user__),
                        )

            if self.valves.cap_max_tokens_to_budget and self._credit_limits_configured(__user__):
                self._cap_max_tokens(body, user_id, model_id, user=__user__)

        return body

    async def stream(
        self,
        event: Any,
        __event_emitter__: Optional[Callable[[Any], Awaitable[None]]] = None,
        __user__: Optional[dict] = None,
        __model__: Optional[dict] = None,
        __metadata__: Optional[dict] = None,
    ) -> Any:
        """Record actual token usage from usage-bearing stream chunks, and
        keep the usage status line ticking while a response streams.

        The web UI path delivers each chunk as a parsed dict; the API path
        (no websocket session) delivers raw SSE lines. The event is always
        returned unmodified — bytes and framing must reach the client intact.
        """
        if not self._enforced_for(__user__):
            return event

        # Liveness: every chunk proves the request is still streaming, so
        # bump its in-flight slot (throttled) ahead of the silence TTL.
        # Runs before the credit-config gate — concurrency tracking must
        # stay live even with all credit limits disabled.
        try:
            self._refresh_inflight(
                __user__["id"],
                __model__["id"] if __model__ is not None else "default_model",
                __metadata__,
            )
        except Exception as e:
            print(f"rate-limiter: in-flight refresh failed: {e}")

        if not self._credit_limits_configured(__user__):
            return event

        # Live status: estimate in-flight decode cost from content deltas.
        # The stream hook is invoked per chunk, so per-chunk state lives in
        # a shared per-instance dict keyed by (user, message).
        _in_w, _cached_w, _out_w = self._weights_for(
            __model__["id"] if __model__ is not None else "default_model"
        )
        if (
            self.valves.show_usage_status
            and __event_emitter__ is not None
            and _out_w > 0
        ):
            try:
                await self._tick_live_status(
                    event, __event_emitter__, __user__, __model__, __metadata__
                )
            except Exception as e:
                print(f"rate-limiter: live status tick failed: {e}")

        if isinstance(event, dict):
            usage = event.get("usage")
            if usage is None:
                response = event.get("response")
                if isinstance(response, dict):
                    usage = response.get("usage")  # Responses API events
        elif isinstance(event, (str, bytes)):
            text = (
                event.decode("utf-8", "replace")
                if isinstance(event, bytes)
                else event
            )
            usage = None
            stripped = text.strip()
            if stripped.startswith("data:"):
                payload = stripped[len("data:") :].strip()
                if payload and payload != "[DONE]":
                    try:
                        data = json.loads(payload)
                    except json.JSONDecodeError:
                        data = None
                    if isinstance(data, dict):
                        usage = data.get("usage")
                        if usage is None:
                            response = data.get("response")
                            if isinstance(response, dict):
                                usage = response.get("usage")
        else:
            return event

        if usage is None:
            return event

        input_tokens, cached_tokens, output_tokens = self._extract_usage(usage)
        if input_tokens <= 0 and output_tokens <= 0:
            return event

        user_id = __user__["id"]
        model_id = __model__["id"] if __model__ is not None else "default_model"
        try:
            self._clear_live_status(__user__, __metadata__)
            self._record_usage(
                user_id,
                model_id,
                input_tokens,
                cached_tokens,
                output_tokens,
                user=__user__,
            )

            # The turn finished: free its in-flight slot now rather than
            # waiting out the silence TTL.
            self._release_inflight(user_id, model_id, __metadata__)

            # Mark this chat turn as accounted, so the outlet hook (which
            # fires after streaming turns too) does not double-charge it.
            metadata = __metadata__ or {}
            chat_id = metadata.get("chat_id")
            message_id = metadata.get("message_id")
            turn_id = metadata.get("oi_rate_limiter_turn_id")
            namespace = self._get_namespace(model_id)
            if chat_id and message_id:
                marker = self._done_marker_key(namespace, user_id, chat_id, message_id)
                self._get_redis().set(marker, "1", ex=900)
            elif turn_id:
                # Bare API turn: keyed on the inlet-minted turn id, which
                # an outlet invocation (Open WebUI v0.12+) can match.
                marker = self._done_marker_key(namespace, user_id, "api-turn", turn_id)
                self._get_redis().set(marker, "1", ex=900)
        except Exception as e:
            print(f"rate-limiter: failed to record stream usage: {e}")

        return event

    async def outlet(
        self,
        body: dict,
        __event_emitter__: Optional[Callable[[Any], Awaitable[None]]] = None,
        __user__: Optional[dict] = None,
        __model__: Optional[dict] = None,
        __metadata__: Optional[dict] = None,
    ) -> dict:
        """Record exact usage for non-streaming web UI turns, as a fallback
        for turns the stream hook did not already account for. Also frees
        the turn's in-flight slot — the primary release path when credits
        are disabled or the stream never reported usage.

        Open WebUI v0.12+ can invoke the outlet for bare API calls too
        (ENABLE_API_OUTLET_FILTERS). Those turns carry no chat/message ids
        in the body; they are identified by the turn id the inlet stashed
        into the request-scoped metadata dict. Turns with no reconstructible
        identity at all are left alone — the silence TTL remains their
        backstop, because a blind FIFO release could free a different live
        request's slot."""
        if not self._enforced_for(__user__):
            return body

        user_id = __user__["id"]
        model_id = (__model__ or {}).get("id") or body.get("model") or "default_model"
        namespace = self._get_namespace(model_id)

        chat_id = body.get("chat_id")
        message_id = body.get("id")
        turn_id = (__metadata__ or {}).get("oi_rate_limiter_turn_id")

        already_recorded = False
        if chat_id and message_id:
            try:
                already_recorded = bool(
                    self._get_redis().exists(
                        self._done_marker_key(namespace, user_id, chat_id, message_id)
                    )
                )
            except Exception:
                return body
        elif turn_id:
            try:
                already_recorded = bool(
                    self._get_redis().exists(
                        self._done_marker_key(namespace, user_id, "api-turn", turn_id)
                    )
                )
            except Exception:
                return body
        if already_recorded:
            # The stream hook already accounted this turn; still refresh the
            # status line so the user sees post-turn numbers.
            if self.valves.show_usage_status and self._credit_limits_configured(__user__):
                await self._emit_usage_status(
                    __event_emitter__, __user__, user_id, model_id
                )
            return body

        # Turn finished without the stream hook accounting it — release the
        # in-flight slot now (marker-gated by `already_recorded` above, so a
        # stream-accounted turn released there cannot double-release), but
        # only when the turn's member is reconstructible.
        if (chat_id and message_id) or turn_id:
            try:
                self._release_inflight(
                    user_id,
                    model_id,
                    {
                        "chat_id": chat_id,
                        "message_id": message_id,
                        "oi_rate_limiter_turn_id": turn_id,
                    },
                )
            except Exception as e:
                print(f"rate-limiter: in-flight release failed: {e}")

        if not self._credit_limits_configured(__user__):
            return body

        usage = body.get("usage")
        if not usage:
            for message in reversed(body.get("messages", [])):
                if (
                    isinstance(message, dict)
                    and message.get("role") == "assistant"
                    and message.get("usage")
                ):
                    usage = message["usage"]
                    break
        if not usage:
            return body

        input_tokens, cached_tokens, output_tokens = self._extract_usage(usage)
        if input_tokens <= 0 and output_tokens <= 0:
            return body

        try:
            # A bare API turn may carry the inlet's non-streaming input
            # estimate as a credit record; exact usage supersedes it, so
            # remove that record before charging the real one.
            if turn_id and not (chat_id and message_id):
                est_key = self._est_marker_key(namespace, user_id, turn_id)
                est_member = self._get_redis().get(est_key)
                if est_member:
                    self._get_redis().zrem(
                        self._credit_key(namespace, user_id), est_member
                    )
                    self._get_redis().delete(est_key)
            self._record_usage(
                user_id,
                model_id,
                input_tokens,
                cached_tokens,
                output_tokens,
                user=__user__,
            )
            # Mark the turn accounted so a repeated outlet invocation (or a
            # late-arriving usage-bearing chunk) cannot double-charge it.
            if turn_id and not (chat_id and message_id):
                self._get_redis().set(
                    self._done_marker_key(namespace, user_id, "api-turn", turn_id),
                    "1",
                    ex=900,
                )
        except Exception as e:
            print(f"rate-limiter: failed to record outlet usage: {e}")

        if self.valves.show_usage_status:
            await self._emit_usage_status(
                __event_emitter__, __user__, user_id, model_id
            )

        return body
