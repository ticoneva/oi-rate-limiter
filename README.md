# Open WebUI Rate Limiter

A filter for [Open WebUI](https://github.com/open-webui/open-webui) that enforces
a per-user concurrency limit and credit budgets (weighted token limits).

## How many credits does my usage cost?

Pricing is per-model (`model_pricing` valve). With the default table, every
**10,000 tokens** consumed costs:

| Model | Fresh input | Cached input | Output |
|---|---|---|---|
| `default`, `scrp-assistant`, `mistral-5-flash*` | **3** | **0.3** | **12** |
| `zai-org/GLM-5.3`, `glm-5.3-1`, `glm-5.3-2` | **6.9** | **0.69** | **24** |
| `scrp-assistant-flash`, `vision`, `Qwen/Qwen4-35B-A3B`, `qwen4-35b-*` | **1** | **0.1** | **4** |

(Cached input = prefix-cache / LMCache hits. Output includes thinking.)

For GLM-5.3, one credit buys ~1,450 fresh input tokens, ~14,500 cached
input tokens, or ~420 output tokens.

Rules of thumb:

1. **Output costs 4× fresh input, thinking included.** A long reasoning
   trace before a short answer can cost more than the question's context.
2. **Continuing a conversation is much cheaper than starting one** —
   repeated history hits cache (0.69 vs 6.9 per 10K tokens on GLM-5.3).
3. **Budgets in plain terms** (defaults: 10,000 credits per 5-hour
   session, 50,000 per week): the session is ~4.2M output tokens or
   ~14.5M fresh input tokens on GLM-5.3 — and ~5× that on the 1-credit
   models.

Typical coding scenarios (GLM-5.3):

| Scenario | ~Credits |
|---|---|
| Quick chat question (few hundred tokens) | ~0.1–0.3 (fractional, accumulates) |
| One coding exchange in a warm session (10K cached context + 800 output) | ~2.6 |
| Fresh 100K-token context (new repo, first read) | ~70 |
| Heavy agentic hour (~150 calls × 8 credits) | ~1,200 |

So the default session budget covers a full 5-hour window of heavy agentic
coding on GLM-5.3 (~8 hours' worth), and the weekly budget ~40 hours of
it — before cache hits, which in practice stretch it considerably.

## Why Redis?

Open WebUI can run with **multiple workers**, each handling requests independently. A rate limiter that stores counts in memory (e.g. a Python `dict`) only knows about the requests it has personally seen. The same user hitting two different workers would never exceed the limit, even though they've made twice as many requests.

This rate limiter uses **Redis sorted sets** as a shared, centralized counter so all workers agree on how many requests each user has in flight, and how many credits they have consumed, and limits are enforced consistently regardless of which worker processes a request.

## Two kinds of limits

**Concurrency** caps how many of a user's requests may be *in flight* at once
(simultaneously admitted, not yet finished) — mirroring how coding-plan
providers actually limit request traffic.

**Credit budgets** count *credits* — weighted tokens. When a model response
finishes, its token usage is charged as:

```
credits = input price    × (prompt_tokens - cached_tokens)   (uncached prefill)
        + cached price   × cached_tokens                    (prefix-cache / LMCache hits)
        + output price   × completion_tokens                (decode)
```

Prices are per-model, configured in the `model_pricing` valve as CSV lines
`model, input, cached_input, output` (per-token credit costs). This mirrors
how prefill and decode are priced differently in practice, and lets cache
hits be discounted. Price every token class at `1.0` and the budget is a
plain total-token limit.

When a budget is exceeded, the rejection message names the tripped window and
quotes the time the limit will lift. Waits under a day are quoted as a time
("12:10 AM"); waits of a day or more include the weekday ("Wed 09:42 PM") so
multi-day recoveries are not mistaken for same-day ones.

**Weekly-window semantics** (`window_mode`) — the weekly budget behaves like
a subscription allowance, in either of two modes:

- **`fixed-anchor` (default)**: the weekly budget is a per-user *period*.
  The period starts with the user's first request (their "anchor", stored in
  Redis) and every `credit_window_minutes` after it, the budget resets to
  full — the next request after expiry starts a fresh period, so idle time
  between periods doesn't consume the fresh allowance (OpenAI Codex
  semantics; z.ai anchors the cycle to the subscription date instead).
  Usage counts only records inside the current period, and a limited user's
  retry time is exact: the period end. A user migrating from `sliding` mode
  gets a one-time amnesty — their next request starts a fresh period and
  prior records don't count. The trade-off: back-to-back periods allow a
  burst of up to 2× budget straddling a rollover, which sliding prevents.
- **`sliding`**: the weekly budget counts credits spent in the trailing 7
  days, recovering gradually as charges age out. The quoted retry time is a
  *cumulative aging* projection: the limit lifts only when the total charge
  of aged-out records exceeds the overage — not when the oldest single
  record expires (a user 20 credits over stays blocked until 20+ credits'
  worth of records age out, which can be days later). At steady usage a
  sliding limit can hold a user throttled indefinitely — the reason
  fixed-anchor is the default.

The session (5-hour) window is always sliding regardless of `window_mode`,
matching z.ai's per-credit 5-hour refresh ("credit quota resets 5 hours
after consumption").

Charges are stored **fractionally** (full precision, 6 decimals) — a short
prompt that costs 0.141 credits records 0.141, so many small requests
accumulate exactly instead of each rounding away to zero. Rounding happens
only at display time, and the budget comparison uses the exact sum.

Because credits are charged with each request's model prices **at write
time**, models with different pricing can share one budget via the same
`rate_limiter_id` — a budget of 1,000,000 credits means 1M *base-model
equivalent* tokens, not 1M raw tokens across mixed models.

### Concurrency limit (in-flight slots)

`max_concurrent_requests` (default 10) caps how many of a user's requests may
run simultaneously per namespace. A request takes a **slot** at admission and
frees it when its usage is recorded (stream final chunk, or the outlet hook
for non-streaming turns). The design's core constraint is that end-of-request
signals are not guaranteed — Open WebUI skips the outlet hook when a client
disconnects mid-stream or the upstream errors — so slots must recover on
their own:

- **Liveness refresh**: every streamed chunk bumps the request's slot, so a
  live stream holds its slot for as long as it generates, however long that is.
- **Silence TTL** (`in_flight_ttl_minutes`, default 5): a slot silent for
  this long is treated as dead and pruned. A cancelled or errored request
  stops producing chunks, so its slot frees within minutes — the TTL is a
  *silence window*, not a maximum request duration.

The failure direction is chosen deliberately: on the odd edge (a genuinely
silent-but-alive request, e.g. a very long time-to-first-token), a slot may
be pruned early and the user briefly exceeds the cap — the limit *softens*
rather than locking anyone out. A leaked slot can never strand a user,
because it self-expires in minutes.

Slots are identified by the turn's `(chat_id, message_id)` when the web UI
supplies them, giving exact release; bare API calls get a per-request **turn
id** the inlet mints and stashes into the request-scoped metadata dict
(`oi_rate_limiter_turn_id`), which Open WebUI threads to the stream and
outlet hooks — so API turns are also exactly releasable (FIFO remains only
when no metadata dict reaches the hooks). Two smaller caveats: admission
check-then-add is not atomic, so a burst of near-simultaneous inlets can
exceed the cap by one or two (the same accepted race the credit holds have);
and API-path outlet accounting relies on Open WebUI's
`ENABLE_API_OUTLET_FILTERS` (v0.11+ only, default on; v0.9.x has no API
outlet at all) — without it, API slots are recovered solely by the stream
hook's usage-bearing final chunk or the silence TTL, and non-streaming API
turns keep their inlet-time estimate charge.
The admin tool's `clear_credit_usage` also deletes in-flight slots, the
manual escape hatch if a user ever reports being stuck.

### Where usage is counted

| Call type | Enforcement | Token accounting |
|---|---|---|
| Streaming API (`/api/chat/completions`, `/api/v1/messages`) | `inlet` check | `stream` hook records actual usage from the final SSE chunk |
| Non-streaming API | `inlet` check | `inlet` records an estimated input-token charge; when the outlet hook fires (v0.12+ with `ENABLE_API_OUTLET_FILTERS`) it is replaced by exact usage |
| Web UI streaming | `inlet` check | `stream` hook records actuals |
| Web UI non-streaming | `inlet` check | `outlet` hook records actuals, deduplicated against the stream hook via a short-lived marker |
| Internal task calls (title/tag generation) | not counted — they bypass chat filters in Open WebUI 0.8.x | |

The filter injects `stream_options: {include_usage: true}` into streaming
requests so OpenAI-compatible backends (vLLM, etc.) report usage in the final
chunk; a client-supplied `stream_options` is preserved.

It also strips an empty `tools: []` from request bodies. Open WebUI's
Anthropic-compatible endpoint (`/api/v1/messages`, used by Claude Code)
passes the array through to OpenAI-compatible backends, which reject it
with a 400 *after* the request was admitted — leaking an in-flight slot
(until the silence TTL) and a credit hold (until `hold_ttl_minutes`).
Claude Code's background helper calls (topic/command detection) are the
known trigger; an empty tools list is semantically identical to no tools,
so removing it is always safe.

### Admission control (holds)

Usage is only visible when a response completes, so without further measures a
user firing many simultaneous requests could pass every per-request check
against the same (empty) history and overrun the budget — throttling would
only start with the next request. To prevent this, every admitted streaming
request *reserves* an estimated charge (an input-token estimate plus an
optional per-request decode reserve) as a **hold** in a short-lived Redis
sorted set. Holds count toward every credit check, so sibling requests see
each other's pending cost and are blocked at the door. When a request's exact
usage is recorded, its hold is released (FIFO) and replaced by the actual
charge; if a request dies without reporting usage (e.g. a client disconnects
mid-stream), the hold expires via its key TTL. With the default
`hold_output_reserve_tokens: 0`, holds reserve prefill cost only — pair them
with `cap_max_tokens_to_budget` to also bound decode on parallel bursts, or
set an output reserve to cover it directly.

### Usage status display

With `show_usage_status` enabled (the default), each request emits a status
event the web UI shows above the reply:

```
Credits: 340/2.0K session (17%) - 4210/10K week (42%)
```

The `status_detail` valve picks the format: `credits` (usage only, the
default) or `credits-model`, which ends the line with the model that priced
the usage — the model's own id when it has a row in `model_pricing`
(exact or glob), else the row that actually charged it (`default`, or
`unpriced (free)` when nothing matched). Useful when several models share
one budget:

```
Credits: 340/2.0K session (17%) - 4210/10K week (42%) [glm-5.3-1]
```

The line shows committed credits plus live holds for each configured window
(session and weekly; only configured limits appear). It is emitted at request
time (showing where the user stands before the new request is charged),
**ticks live while a response streams** (every `status_interval_seconds`,
adding an estimate of the in-flight response's decode cost from its generated
content), and is refreshed after a web-UI turn completes. Users can hide the
line for themselves via the filter's user valves — hiding it does not affect
enforcement. API clients ignore status events entirely.

The `status_unit` valve (filter-wide, with a per-user override in the user
valves) picks the unit and precision of the amounts. It is a dropdown in the
valve editor, with the explanation in the option labels. Three Open WebUI
editor quirks shape it: a pydantic `Enum` field renders as an untitled text
box (not a dropdown); a select field's `description` is shown as the
dropdown's placeholder — i.e. duplicated as its first item — so select
valves carry `{value, label}` options and no description; and Open WebUI
always attaches a `UserValves` instance with field defaults to users who
never saved their own, so the per-user override must default to None
("Default" in the editor) rather than any unit, or it would permanently
shadow the filter-wide valve:

| Unit | Example | Use |
|---|---|---|
| `credits` (default) | `0.14/10K session` | Whole credits; two decimals below 100 so light usage is still visible |
| `milli-credits` | `141 mC/10M mC session` | Thousandths — a single short prompt's effect is visible; for debugging |
| `raw` | `0.141/10000 session` | The unrounded fractional value |

To discount cache hits, vLLM must be started with
`--enable-prompt-tokens-details` so usage includes
`prompt_tokens_details.cached_tokens`. When the field is absent (other
backends, or vLLM without the flag) the full prefill is charged — the filter
fails toward overcharging, never undercharging. `cached_tokens` covers both
vLLM's own prefix cache and LMCache-served KV (external hits are folded into
the same field).

## Configuration

| Setting | Default | Description |
|---|---|---|
| `max_concurrent_requests` | 10 | Max simultaneous in-flight requests per user (None disables) |
| `in_flight_ttl_minutes` | 5 | Silence window after which an unresponsive in-flight slot is released |
| `credits_per_minute` | (disabled) | Credit budget per minute per user |
| `credits_per_session` | 10000 | Credit budget per session window (5 hours) |
| `session_window_minutes` | 300 | Session credit window duration in minutes |
| `sliding_window_credits` | 50000 | Credit budget per credit window (weekly) |
| `credit_window_minutes` | 10080 | Credit sliding window duration in minutes (7 days) |
| `user_credit_overrides` | (empty) | Per-user CSV overrides, one line per user: `user, session, week, minute` (`user` = ID, email, or name; blank field keeps default, e.g. `alice@example.com,,60000`; `none`/`unlimited` disables a window; `#` comments allowed) |
| `window_mode` | fixed-anchor | Weekly-window semantics: `fixed-anchor` (budget resets fully every 7 days, period anchored to the user's first request — z.ai/OpenAI subscription style) or `sliding` (budget counts credits spent in the trailing 7 days) |
| `model_pricing` | (see below) | Per-model credit pricing, one CSV line per model: `model, input, cached_input, output` (per-token costs). `model` is the Open WebUI model id; globs like `gpt-4*` match several models; the `default` row prices any unmatched model (no row at all → free). Last matching row wins; `#` comments allowed |
| `inject_usage_stream_options` | True | Inject `stream_options.include_usage` into streaming requests |
| `estimate_nonstreaming_tokens` | True | Charge an input estimate for non-streaming API calls |
| `chars_per_token` | 3.0 | Characters per token for the non-streaming estimate (use ~1.5–2 for CJK-heavy traffic) |
| `cap_max_tokens_to_budget` | False | Clamp `max_tokens` to the remaining budget ÷ the model's output price |
| `hold_credits_at_inlet` | True | Reserve estimated credits at admission so simultaneous requests block at the door |
| `hold_output_reserve_tokens` | 0 | Decode tokens reserved per hold, on top of the input estimate |
| `hold_ttl_minutes` | 15 | Lifespan of a hold whose request never reports usage |
| `show_usage_status` | True | Emit a status line at request time showing credit consumption per session/window |
| `status_detail` | credits | Status-line format: `credits` (usage only) or `credits-model` (usage + `[pricing model]` suffix — the model's id if it has a pricing row, else the row that charged it) |
| `status_unit` | credits | Display unit in the status line: credits, milli-credits (thousandths), or raw |
| `status_interval_seconds` | 5 | Minimum interval between live status updates during streaming |
| `enabled_for_admins` | True | Whether admins are also rate-limited |
| `redis_url` | `redis://redis-valkey:6379/0` | Redis connection URL |
| `rate_limiter_id` | (empty) | Namespace for this limiter; leave empty to use the model ID, or set the same ID on multiple instances to share a combined budget |

The default `model_pricing` table (prices ÷ 10,000 to per-token costs —
z.ai GLM-5.3 keeps z.ai's coding-plan multipliers for comparability):

```
default, 0.0003, 0.00003, 0.0012
scrp-assistant, 0.0003, 0.00003, 0.0012
mistral-5-flash, 0.0003, 0.00003, 0.0012
mistral-5-flash-1, 0.0003, 0.00003, 0.0012
mistral-5-flash-2, 0.0003, 0.00003, 0.0012
zai-org/GLM-5.3, 0.00069, 0.000069, 0.0024
glm-5.3-1, 0.00069, 0.000069, 0.0024
glm-5.3-2, 0.00069, 0.000069, 0.0024
scrp-assistant-flash, 0.0001, 0.00001, 0.0004
vision, 0.0001, 0.00001, 0.0004
Qwen/Qwen4-35B-A3B, 0.0001, 0.00001, 0.0004
qwen4-35b-1, 0.0001, 0.00001, 0.0004
qwen4-35b-2, 0.0001, 0.00001, 0.0004
```

One filter instance prices any number of models this way — no need for a
per-model filter just to give each model its own multipliers.

## Redis layout

- `oi-rate-limiter:{namespace}:{user_id}:inflight` — in-flight request slots;
  sorted-set members are `{chat_id}:{message_id}` (web UI turns) or
  `api:{turn_id}` (bare API calls; the inlet mints the turn id and stashes
  it in the request metadata), scored by
  last activity and TTL-bounded by the silence window
- `oi-rate-limiter:{namespace}:{user_id}:credits` — credit records; sorted-set
  members are `{timestamp}:{uuid}:{uncached_in}:{cached_in}:{out}:{charged}`
  so raw splits survive for reporting and re-derivation
- `oi-rate-limiter:{namespace}:{user_id}:anchor:weekly` — start timestamp of
  the user's current fixed-anchor weekly period (created on first request,
  rolled forward at period expiry); absent in `sliding` window_mode
- `oi-rate-limiter:{namespace}:{user_id}:holds` — admission holds; members are
  `{timestamp}:{uuid}:{amount}`, TTL-bounded
- `oi-rate-limiter:{namespace}:{user_id}:done:{chat_id}:{message_id}` —
  15-minute markers preventing stream/outlet double-counting; bare API turns
  use `done:api-turn:{turn_id}`
- `oi-rate-limiter:{namespace}:{user_id}:est:{turn_id}` — short-lived pointer
  from a bare API turn to the credit record holding its inlet-time estimate,
  so the outlet can replace the estimate with exact usage

The namespace is `rate_limiter_id` when set, else the model ID. Credit prices
are baked into records at write time (per model, per instance), so retuning
`model_pricing` affects future usage only.

## Installation

1. Install the `redis` Python package:

```bash
pip install redis
```

2. Place `rate-limiter.py` in the Open WebUI filters directory (or paste it
   into Admin Panel → Functions).

3. Set `redis_url` to match your Redis/Valkey instance.

4. Optional, for cache-hit discounts: restart vLLM with
   `--enable-prompt-tokens-details` and set the models' `cached_input` prices
   in `model_pricing` below their input prices.

## Admin tool

`credit-admin-tool.py` is a companion Open WebUI **tool** (not a filter). It
reads the same Redis data the filter writes, so point its `redis_url` at the
same instance.

- **`query_credit_usage(user="", namespace="")`** — per-namespace summary of
  a user's consumption: total charged, token split (uncached/cached input,
  output, cache-hit rate), and credit totals for the session (5h), weekly,
  and all-time windows. The session and weekly lines each report usage as
  `used of budget (percent)` against the tool's `credits_per_session` and
  `sliding_window_credits` valves — keep them equal to the filter's valves
  of the same names (the window-length valves too, and `window_mode`) for
  exact percentages, or set a limit to None to report that window without a
  budget. In `fixed-anchor` mode (default) the weekly line reads the user's
  period anchor from Redis and reports the exact reset time, e.g.
  `week: 4500 of 10000 budget (45.0%) — resets in 3.2 days (Wed 09:42 PM)`;
  with no anchor yet it reports 0 until the user's next request starts
  their first period. In `sliding` mode, a window at or over its budget
  instead projects its recovery time, e.g.
  `week: 50018.7 of 50000 budget (100.0%) — over budget, recovers in 2.6 days (Wed 09:42 PM)`,
  using the same cumulative-aging math as the filter's rejection message
  (records only — pending holds are not read, so a hold-driven overage may
  recover sooner than projected). `user`
  accepts a user ID, email, or name. Names are
  resolved case-insensitively; an exact name match wins over substring
  siblings, and a name matching multiple users returns an error listing the
  candidates instead of guessing.
- **`adjust_credit_usage(user, amount, reason="", namespace="", confirm=false)`** —
  admin-only. Grants (positive) or deducts (negative) credits by appending a
  signed manual-adjustment record to the same credit ledger the filter sums.
  The user's remaining budget changes immediately; the record keeps a
  sanitized copy of `reason` and shows up in usage reports as a "manual
  adjustments" line. Scoped to one namespace or all of the user's namespaces.
- **`clear_credit_usage(user, namespace="", confirm=false)`** — admin-only.
  Deletes the user's credit records (and pending holds, in-flight slots, and
  weekly-window anchors) for one namespace or all, resetting their budget
  and freeing their concurrency slots. Requires `confirm=true` to act, so a
  model misunderstanding cannot wipe data. This is also the escape hatch if
  a user ever reports being stuck at the concurrency limit.

Permissions: **admins** may query, adjust, and clear anyone's usage (an empty
`user` means themselves). **Everyone else** may only **query their own**
usage — leave `user` empty (or pass their own ID); naming any other account
is refused without confirming whether it exists. `adjust` and `clear` are
admin-only in all cases.

All failures return as error messages rather than exceptions. Being a tool,
it is invoked by the model when someone asks in chat ("how many credits do I
have left?" / "how many credits has Alice used this week?"); give the model
the tool via Workspace → Tools. Restrict tool access to admins if you don't
want regular users asking about their own usage via chat, or leave it
accessible to let users self-serve.

User lookup works against both Open WebUI generations — the sync user
repository of v0.8.x and the async one of v0.9+ — and any backend lookup
failure is returned as an error message rather than silently querying Redis
with an unresolved name.

## Top-users tool

`top-users-tool.py` is a second companion tool, also admin-only: a
leaderboard over the same credit ledger. It ranks users by **credits
charged** in a look-back window rather than request counts (request-count
keys were removed in filter v1.0.0, and credits are the budget that
matters anyway).

- **`get_top_model_users(model_prefix="", top_n=10, time_window="1h")`** —
  ranks users by total charged credits. `model_prefix` matches namespaces
  (model ID or `rate_limiter_id`) as a prefix, so a partial model ID covers
  all its variants and an empty value ranks across all namespaces, with one
  user's namespaces aggregated into a single total. `time_window` takes
  `30s` / `5m` / `2h` / `2d` / `1w`-style values. User names are resolved
  via the same sync/async-agnostic lookup as the admin tool, degrading to
  raw IDs when lookup fails. Fractional charges and the admin tool's manual
  adjustments are both included in the totals.
- **`get_inflight_users(model_prefix="", top_n=10)`** —
  ranks users by **live in-flight requests** right now (reading the filter's
  `:inflight` and `:holds` sorted sets). Shows each user's total active
  slots, web UI vs API split, per-namespace counts, pending credit holds,
  and idle age since admission or last 60s stream heartbeat, filtering out
  stale slots/holds past `in_flight_ttl_minutes` / `hold_ttl_minutes`.

Point its `redis_url`, `in_flight_ttl_minutes`, and `hold_ttl_minutes` at
the filter's valves of the same names, and deploy via Workspace → Tools
like the admin tool. Like the admin tool, all failures return as error
strings, never exceptions.

> v0.3.0 is a rewrite for the credit-era Redis layout: v0.2.0 read the
> pre-v1.0.0 request-count keys, which no longer exist, so it silently
> returned empty or nonsense on current deployments.

## Testing

`test-rate-limiter.py` runs the filter against `fakeredis` with all three
hooks simulated (web-UI dict chunks, API raw-SSE chunks, outlet payloads) and
shared-state multi-instance scenarios:

```bash
pip install --user fakeredis pydantic
python3 test-rate-limiter.py
python3 test-credit-admin-tool.py
python3 test-top-users-tool.py
```

## License

MIT
