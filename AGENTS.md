# CLAUDE.md

Open WebUI rate limiter: a filter (`rate-limiter.py`) enforcing a per-user
concurrency limit + fractional credit budgets (z.ai GLM Coding Plan
semantics), an admin tool (`credit-admin-tool.py`) for querying,
adjusting, and clearing usage, and a leaderboard/live-monitor tool
(`top-users-tool.py`) for top credit spenders and active in-flight
requests. Full user documentation is in README.md — read it for valves,
pricing math, and design rationale. This file carries what an agent needs
operationally and the traps that cost debugging time.

## Testing

```bash
python3 test-rate-limiter.py        # filter suite
python3 test-credit-admin-tool.py   # admin tool suite
python3 test-top-users-tool.py      # top-users leaderboard suite
```

Plain scripts, no framework — `check(name, cond)` counters, exit 1 on any
failure. All must pass before committing. Tests exec the source files via
`importlib` and run against `fakeredis`; Open WebUI's user repository is
mocked (both sync v0.8-style and async v0.9+ APIs).

fakeredis does not implement Lua `eval` — anything needing atomicity (e.g.
check-and-add admission) cannot be tested with scripts; we accept the race
instead.

## The live deployment (important)

- Runs at https://scrp-chat.econ.cuhk.edu.hk / scrp-chat-2, backed by
  Postgres and Redis (Valkey). scrp-chat resolves to the login node itself,
  which nginx-proxies to the container on `scrp-control-2:8086`
  (`/etc/nginx/sites-available/chat`).
- **The running Open WebUI is v0.12.5** (container `open-webui-v0.12.5`,
  seen via `docker ps` on scrp-control-2 2026-11-14; earlier verified
  v0.12.3 via `GET /api/version` on both hostnames — re-verify by that
  method when it matters). Never trust `oi-launch.sh` for the
  version — it has been stale before. `/api/version` is the direct check.
  Diffing deployed `function`/`tool` content against local files confirms
  what filter/tool code is actually running.
- **`ENABLE_API_OUTLET_FILTERS` is not set in the real launch script** —
  v0.12.3's default is True, so **API-path outlet filters are ON** on this
  deployment. (The repo's `oi-launch.sh` says "false"; it is stale — the
  launch script is unreliable for flags, not just versions. Confirmed by the
  owner 2026-11-02; the running container cannot be inspected directly — no
  docker/SSH access from login nodes.)
- Postgres (reachable from login nodes): `scrp-control-2:5432`, db
  `openwebui_test`, user `openwebui_user`, password in `oi-launch.sh`. The
  `function` and `tool` tables hold the deployed source of filters/tools —
  diff against local files to confirm what's actually running.
- **Redis is NOT reachable from login nodes**: the Valkey container runs on
  scrp-control-2's internal Docker network (`redis-valkey:6379`, no
  published port) and scrp-control-2 accepts no SSH from login nodes. Live
  ledger inspection requires running code through the deployment itself
  (e.g. the admin tool in chat); diagnose from code + valves otherwise.
- **On scrp-control-2 itself**, `redis-cli -h <IP>` works against the
  Valkey container's bridge IP (get it with `docker inspect -f
  '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' redis-valkey`;
  172.18.0.2 as of 2026-11-14). `docker exec` has been broken HOST-WIDE
  since ~2026-11-06 (every exec dies on an AppArmor error, ExitCode -1),
  which is also why both containers show "(unhealthy)" — their healthchecks
  run via exec. Inspect with `docker inspect`/`docker logs`/bridge-IP
  redis-cli instead; don't trust the unhealthy badges.
- **Valkey runs with `timeout 1800`** (idle non-pubsub connections reaped
  after 30 min — not the default 0; provenance of the setting unknown, it
  may return on container restart unless persisted). This surfaced as
  `Error 32 ... Broken pipe` on the admin tool (its pool sits idle for
  hours between invocations; the filter's never does). Fixed client-side
  in v1.4.1/v0.8.1 via `socket_keepalive=True, health_check_interval=30`
  in `_get_redis` (redis-py PINGs a pooled connection idle >=30s before
  reuse and reconnects transparently — keep these options in future
  client construction). Server-side `CONFIG SET timeout 0` (2026-11-14,
  runtime only) was also applied; if broken pipe recurs after a Valkey
  restart, re-check this setting first.
- Deployment = paste the .py into the function/tool in the Open WebUI UI
  (Workspace → Functions/Tools). Editing reloads the module. There is no
  file-based deploy.
- Open WebUI made its whole user repository `async` in v0.9.0. Code calling
  `Users.*` must handle both sync and coroutine returns (see
  `_resolve_user`'s `run()` helper in credit-admin-tool.py).

## Open WebUI valve-editor quirks (all regression-tested)

1. A pydantic `Enum` valve does NOT render as a dropdown — it serializes as
   a `$ref` with no inline title and shows up as an untitled text box.
   Dropdowns require a plain `str` field with
   `json_schema_extra={"input": {"type": "select", "options": [...]}}`.
2. A select field's `description` is passed as the dropdown's placeholder,
   which renders as a duplicated disabled first item. Select valves must
   carry `{value, label}` option objects and no description.
3. Open WebUI ALWAYS attaches a `UserValves` instance to `__user__` — with
   field defaults for users who never saved anything. A UserValves field
   with a non-None default therefore permanently shadows the filter valve.
   Optional per-user overrides must default to None ("Default" in the UI).
4. A multi-line `<textarea>` requires a plain `str` field with no `enum`
   and no `input` in `json_schema_extra` (verified in v0.12.5
   `Valves.svelte` — `Optional[str]` loses the `"string"` schema type and
   falls back to a single-line text input). Used by `user_credit_overrides`.

`__user__` is a flat `model_dump()` dict: id/name/email/role at top level
(verified v0.8.10 and v0.11.0). Filters may define `async def` hooks; the
middleware awaits them.

## Redis layout (namespace = rate_limiter_id, else model id)

- `oi-rate-limiter:{ns}:{user}:inflight` — concurrency slots; members
  `{chat_id}:{message_id}` (web UI, exact release) or `api:{turn_id}` (bare
  API; the inlet mints the turn id and stashes it in the request-scoped
  metadata dict as `oi_rate_limiter_turn_id`, which the stream/outlet hooks
  read back — exact release. FIFO only when no metadata dict reaches the
  hooks); score = last activity; TTL = silence window. Note: admitting a
  new slot refreshes the key TTL without pruning expired members unless
  `_concurrency_limited` runs, so `top-users-tool.py`'s `get_inflight_users`
  filters members by `score > now - in_flight_ttl_minutes * 60` rather than
  using `ZCARD`.
- `oi-rate-limiter:{ns}:{user}:credits` — `{ts}:{uuid}:{uncached}:{cached}:{out}:{charged}`,
  charged is fractional (6 decimals); whole amounts serialize as integers
  so legacy records coexist
- `oi-rate-limiter:{ns}:{user}:holds` — `{ts}:{uuid}:{amount}`, fractional
- `oi-rate-limiter:{ns}:{user}:done:{chat}:{message}` — 15-min markers
  deduplicating stream/outlet double-recording; bare API turns use
  `done:api-turn:{turn_id}`
- `oi-rate-limiter:{ns}:{user}:est:{turn_id}` — points at the credit record
  holding a bare API turn's inlet-time non-streaming estimate, so an outlet
  invocation replaces it with exact usage instead of double-charging
- `oi-rate-limiter:{ns}:{user}:anchor:weekly` — start of the user's current
  fixed-anchor weekly period (filter v1.4.0+; `window_mode` valve, default
  fixed-anchor). Created on first request, rolled to `now` at period expiry
  (OpenAI-Codex-style first-use anchoring). Session/minute windows are
  always sliding. Admin tool's clear deletes anchors.

## Hook wiring (verified against v0.12.3 middleware source AND live probes)

- `inlet`: concurrency check → credit check → admit slot (+ hold for
  streaming, estimate for non-streaming API calls)
- `stream`: per-chunk liveness refresh of the in-flight slot (runs even
  with credits disabled); usage-bearing final chunk records exact charge,
  releases the slot, sets done marker
- `outlet`: marker-gated release + exact usage fallback. On v0.12.3 with
  ENABLE_API_OUTLET_FILTERS on (this deployment — flag unset, default
  True), the outlet also fires for bare API calls
  (`/api/chat/completions`, `/api/v1/messages`): the filter identifies
  them by the inlet-stashed turn id (done marker `done:api-turn:{turn_id}`,
  estimate replacement via `est:{turn_id}`), so non-streaming API turns get
  exact usage instead of their inlet-time estimate and slots are released
  exactly. Outlet calls with NO reconstructible identity skip the release
  rather than FIFO-pop (a blind pop could free another live request's
  slot). On deployments with the flag off, API slots/holds are released
  only by the stream hook's usage-bearing final chunk, else the TTLs, and
  non-streaming API turns keep their estimate charge. The filter is one
  version for all regimes — feature detection, no version sniffing.
- Inlet exceptions on API paths always surface as **HTTP 400**
  `{"detail": ...}` — `process_chat` wraps every filter exception as 400,
  never 429 — so Claude Code/OpenCode treat limiter rejections as
  non-retryable and fail the turn.
- A request admitted then rejected by the BACKEND (e.g. vLLM 400) fires no
  release hook: its slot leaks for the full silence TTL and its hold for
  hold_ttl. Client disconnect mid-stream likewise fires NO hook. The
  failure direction is deliberately over-admission, never lockout.
- `/api/v1/messages` (Anthropic Messages API, used by Claude Code) in
  v0.12.3: main.py converts the payload to OpenAI format, routes through
  the same `chat_completion` pipeline (all filters apply), then converts
  the OpenAI SSE stream back to Anthropic events — filter stream hooks see
  the OpenAI-format chunks, before conversion. Direct-to-Anthropic
  backends instead take a `passthrough_anthropic_messages` path that
  bypasses this conversion (not our setup: backends are vLLM).
- Conversion traps hitting Claude Code: the v0.9.6-era
  `convert_anthropic_to_openai_payload` passed an empty `tools: []` through
  to vLLM, which 400s — leaking a slot and hold per helper request (the
  filter strips `tools: []` at inlet since v1.1.4, neutralizing the leak).
  **Fixed upstream in v0.12.3** (the converter guards
  `if anthropic_payload.get('tools'):`), but the inlet strip stays as
  defense for older/bespoke deployments. The stream converter still drops
  `reasoning_content` and reports `input_tokens: 0` in `message_start`.
- Verify Open WebUI behavior by fetching the specific tag's source, e.g.
  `https://raw.githubusercontent.com/open-webui/open-webui/v0.12.3/backend/open_webui/utils/middleware.py`
  (v0.12.3 also split the Anthropic conversion into
  `backend/open_webui/utils/anthropic.py`)

## Conventions

- Releases bump the frontmatter `version:` in both files; commits are
  conventional-style one-liners with detail paragraphs.
- Frontmatter: `author: Vinci Chow`, `author_url: https://github.com/ticoneva`.
- All error paths in the admin tool return strings, never raise — the model
  reads them in chat.
- Default pricing (per 10K tokens → per-token in `model_pricing`, ÷10,000):
  GLM-5.3 models 6.9/0.69/24; scrp-assistant & mistral-5-flash* 3/0.3/12;
  scrp-assistant-flash, vision, qwen4-35b* 1/0.1/4. Default budgets:
  10,000/5h session, 50,000/week (v1.6.1 defaults, replacing the z.ai Lite
  2000/5h + 10000/week numbers). GLM-5.3's row keeps z.ai coding-plan
  multipliers for comparability, but with cached at 0.69 not 1.7.
- Per-model pricing (filter v1.6.0+): the three weight valves were replaced
  by one `model_pricing` CSV textarea (`model, input, cached_input, output`
  per line; globs, a `default` row, last-match-wins; unmatched models are
  free, not error). Plain `str` field with no enum/input in
  `json_schema_extra` so the valve editor renders a textarea.
- Status display (filter v1.6.2+): `show_usage_status` defaults to True, and
  a `status_detail` select valve picks `credits` (usage only) vs
  `credits-model` (usage + `[model]` suffix on the status line — the model's
  own id if a pricing row matched it, else the row that charged it:
  `default` / `unpriced (free)`).
- Per-user credit overrides (`user_credit_overrides`, filter v1.5.0+) live
  only on `rate-limiter.py` (CSV lines `user, session, week, minute`;
  blank cell inherits default, `none`/`unlimited`/`off` disables a window).
  `credit-admin-tool.py` reports against its own global budget valves.
