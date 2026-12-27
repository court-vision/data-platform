# Court Vision — Data Platform

Standalone ETL service for the Court Vision fantasy basketball platform. Handles all data pipelines: fetching from the NBA API and ESPN, transforming stats, and writing to the shared PostgreSQL database. The backend API reads from that database but never calls pipelines directly — all pipeline triggering goes through this service.

Runs on port **8001** (private, Railway internal network) with a separate public dashboard on **8080**.

## System Context

```
gofer  ──POST──►  data-platform (port 8001)  ──writes──►  PostgreSQL
                                                                      │
                                                              backend (port 8000)
                                                                      │
                                                               frontend (Next.js)
```

- **gofer** (Go) fires scheduled HTTP POSTs to trigger pipeline groups
- **data-platform** fetches from NBA API / ESPN / Yahoo, transforms data, upserts to PostgreSQL
- **backend** reads from PostgreSQL to serve user-facing API routes — no ETL code lives there

## Tech Stack

| Layer | Technology |
|---|---|
| Web framework | FastAPI 0.128, Uvicorn |
| ORM / DB | Peewee 3.18, psycopg2-binary, PostgreSQL |
| Data validation | Pydantic v2, pydantic-settings |
| NBA data | nba_api 1.9, curl-cffi |
| Data processing | pandas, numpy |
| Resilience | tenacity (retry), circuitbreaker |
| Logging | structlog (JSON + console modes) |
| Email alerts | Resend |
| Auth | Bearer token (`PIPELINE_API_TOKEN`) |
| Container | Docker (python:3.12-slim-bookworm) |

## Directory Structure

```
data-platform/
├── main.py                  # Private app (port 8001) — all routes
├── main_public.py           # Public app (port 8080) — dashboard + triggers only
├── entrypoint.sh            # Starts both servers in the same container
├── Dockerfile
├── pyproject.toml
├── requirements.txt
├── requirements-dev.txt
│
├── api/v1/
│   ├── pipelines.py         # Pipeline trigger endpoints (/v1/internal/pipelines/*)
│   ├── live.py              # Live schedule endpoint for gofer (/v1/live/*)
│   ├── live_plays.py        # Reads the plays of the games in play, answers what changed (/v1/internal/live-plays)
│   ├── dashboard.py         # Pipeline monitoring dashboard (/v1/dashboard/*)
│   ├── projections.py       # Projections editor (/v1/dashboard/projections/*)
│   ├── metrics.py           # What our services measure about themselves (/v1/dashboard/metrics*)
│   ├── model_scores.py      # How the pricing model did, its ideas and its refits (/v1/dashboard/model*)
│   ├── night_prices.py      # Keeps tonight's prices when the engine has priced again (/v1/internal/night-prices)
│   └── quality.py           # Data quality check endpoints (/v1/internal/quality/*)
│
├── pipelines/
│   ├── __init__.py          # PIPELINE_REGISTRY + run_pipeline / run_all helpers
│   ├── base.py              # BasePipeline — template method, async execution, execution lock
│   ├── config.py            # PipelineConfig dataclass, PipelineCategory enum
│   ├── context.py           # PipelineContext — run tracking, logging, timing, game date
│   ├── gates.py             # Pure batch-gate decisions (windows, ESPN batch gate)
│   ├── player_game_stats.py
│   ├── player_season_stats.py
│   ├── player_advanced_stats.py
│   ├── player_ownership.py
│   ├── player_rolling_stats.py
│   ├── player_profiles.py
│   ├── team_stats.py
│   ├── game_schedule.py
│   ├── game_start_times.py
│   ├── daily_matchup_scores.py
│   ├── live_game_stats.py
│   ├── lineup_alerts.py
│   ├── extractors/
│   │   ├── base.py          # BaseExtractor
│   │   ├── nba_api.py       # NBAApiExtractor (PlayerGameLogs, BoxScore, etc.)
│   │   ├── espn.py          # ESPNExtractor (ownership, matchup scores)
│   │   └── yahoo.py         # YahooExtractor
│   └── transformers/        # A source's rows in our words (plays, news, minutes, category scores)
│
├── core/
│   ├── settings.py          # Pydantic Settings — all env vars with defaults
│   ├── locks.py             # Advisory-lock execution locks (one run per pipeline)
│   ├── job_manager.py       # In-memory background job tracking
│   ├── middleware.py        # CORS, request logging
│   └── db_middleware.py     # Per-request DB connection management
│
├── db/
│   ├── base.py              # The connection pool, plugged into cv-core's tables; init_db(), close_db()
│   └── models/              # Only the tables the backend never touches; the rest are cv_core.db.models
│       ├── data_quality_run.py / data_quality_check.py
│       └── nba/             # PipelineBatch (every batch *decision*), CronJobRun, PlayoffSeries,
│                            # ModelScore, NightLine, NightPrice, MorningInputs, InjuryReport
│
├── schemas/                 # Pydantic response models (pipeline, dashboard, quality)
├── services/
│   ├── data_quality_service.py  # Runs the checks, keeps a failed check's offending rows
│   ├── consistency_checks.py    # Cross-table checks: one table held against another
│   ├── quality_check.py         # The shape of one check
│   ├── model_scores.py          # The pricing model's scored nights, read: misses, leans, findings
│   ├── model_lines.py           # Projected against actual: a season's nights, a night's players, a player's nights
│   ├── model_versions.py        # The model's refits, and which one the engine prices from
│   ├── model_tuning.py          # When a refit is made and tried, without anyone pressing a button
│   ├── model_ideas.py           # What has been tried on the pricing model, as the engine tells it
│   ├── night_prices.py          # Tonight's prices, kept as the engine changes them
│   └── notification_service.py  # cv-core's alert sender with this service's settings
├── utils/
│   ├── patches.py           # Monkey-patches nba_api (applied before any imports)
│   └── nba_cdn.py
├── static/                  # NBA schedule JSON files, the fitted projection coefficients
├── dashboard/               # React dashboard (bun + Vite) — see "Dashboard (React app)"
├── fits/                    # NOT part of the service: the Python copy of the two projection
│                            # models and the coefficient fits that measure it (see below)
├── tests/
└── scripts/                 # Utility scripts (OpenAPI and contract exports),
                             # the fits' entry points and the pricing engine's parity recorders
```

### `fits/`: the projection models as Python, kept offline

Every projection Court Vision stores or shows is worked out by the pricing engine in the features
service (Rust): the live projection each morning, the analyst's pair and its reading of the season,
a note tried in the editor, the preseason projection. No model runs in this service, and
`services/` holds only what the facts are carried in (`live_projection_shapes.py`,
`projection_shapes.py`) and the reads (`live_projection_inputs.py`, `projection_inputs.py`).

The models still exist as Python, in `fits/`, for one reason: the coefficients are fitted offline in
Python (`scripts/fit_live_projection.py`, `scripts/fit_cv_projection.py`), and a fit measures a model
by running it on past seasons. The folder is not copied into the Docker image, and
`tests/unit/test_fits_stay_offline.py` fails if anything under `api/`, `core/`, `db/`, `pipelines/`,
`schemas/`, `services/` or `utils/` imports it.

Two models that must stay one: a rule changed in the engine is changed in `fits/` in the same
sitting, and the engine's parity files are recorded again from here
(`scripts/dump_engine_corpus.py` for the live model's mornings; features'
`engine/tests/preseason/gen.py` for the preseason model's leagues). Its tests then hold the engine to
the copy bit for bit, which is what makes a fit on the copy a fit of the model in use. The tests of
this service reach the copy in one place, the stand-in that answers for the engine
(`tests/engine_standin.py`).

### Trying an idea for the model on past seasons

The engine's replay (features, `engine/src/replay/`) prices any past morning again, on the weights in use
or on others, and scores it as the Model page scores last night. It runs on a copy of the tables, which
`scripts/pull_replay_db.py` fills through the public query route: eight seasons in about ten minutes, and
only this season's again the next time. What it reads that nothing else does is written here:

- the NBA's old injury reports, by the `injury-report-history` pipeline;
- what the engine built each morning's `cv_live` rows from (`nba.morning_inputs`): one document a day, the
  engine's own, stored in the transaction that stores the rows, so that the morning can be built again
  exactly as it was. Nothing here reads inside it. Only the mornings built since migration 0084 have one;
  an earlier one is replayed from the box scores and the injury reports, close to what was stored but not
  the same.

### What features and the backend take and answer: `typestry`

Every question this service asks another goes through `services/service_client.py`, with a `Route` from
[typestry](https://github.com/court-vision/typestry): the types there are generated from the answering
service's own code, so nothing here describes a message by hand. Each service has a door on top of it:

- features (`typestry.features`): `services/features_client.py`, which `engine_client.py`,
  `valuation_client.py` and `ledger_rebuild.py` ask through
- the backend (`typestry.backend_jobs`): `services/backend_door.py`, which `backend_client.py` (a team's
  lineup and daily actions), `analyst_client.py` and `ai_spend_client.py` ask through

`Route.read` holds an answer to its type, strictly, so those clients check only what a type can't say,
such as an answer that is not about every player asked for. Pyright holds the code to the same types,
over the modules named in `pyrightconfig.json`, and CI runs it. The tests' fakes of the two services
answer through `tests/features_fakes.py` and `tests/backend_fakes.py`, which read them the same way.

When a message changes in one of them: bump typestry's commit in `requirements.txt`, run `pyright`, and
fix what it names.

## Shared code: cv-core

Anything this service and the backend both need is written once, in
[cv-core](https://github.com/court-vision/cv-core), pinned in `requirements.txt`: the tables both
touch (`cv_core.db.models`), the calendar and season rules, ESPN's words and ids, the scoring
formula, the alert sender, logging, crypto. Import it from there. Nothing is copied from the
backend, so there is no check that two copies agree.

`db/models/` here holds only the tables the backend never touches. When it needs one of them, the
model moves to cv-core. The cv-core README says how a new table or column is added, and in which
order the pull requests merge.

`db/base.py` makes this service's connection and plugs it into those tables (`use_database`);
`core/settings.py` gives cv-core this service's season and credential keys.

## Setup & Installation

```bash
cd data-platform

# Create and activate a virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install runtime dependencies
pip install -r requirements.txt

# Install the local package (db/, utils/, core/ as importable packages)
pip install -e .

# Install dev/test dependencies
pip install -r requirements-dev.txt
```

## Environment Variables

Copy `secrets.env` to `.env` (or export directly). All settings are in `core/settings.py`.

| Variable | Required | Default | Description |
|---|---|---|---|
| `DATABASE_URL` | Yes | — | PostgreSQL connection URL (e.g. `postgresql://user:pass@host/db`) |
| `PIPELINE_API_TOKEN` | Yes | — | Bearer token required by all `/v1/internal/*` endpoints |
| `DB_POOL_STALE_TIMEOUT_SECONDS` | No | `3600` | Age, from when it was opened, at which the pool drops a connection. Was 300: every connection died at five minutes and the next burst reconnected one at a time |
| `ESPN_YEAR` | No | derived (season end year, e.g. `2027`) | ESPN Fantasy season year; set to pin |
| `ESPN_LEAGUE_ID` | No | `993431466` | ESPN Fantasy league ID |
| `NBA_SEASON` | No | derived from today (`"2026-27"` from Aug 1, 2026) | nba_api season string; also selects `static/schedule{yy}-{yy}.json`; set to pin |
| `NBA_API_PROXY_URL` | No | — | Residential proxy for stats.nba.com (cloud IPs are sometimes blocked) |
| `ESPN_GATE_MAX_ATTEMPTS` | No | `3` | Runs per night an ESPN-gated pipeline may start before the gate stops retrying |
| `LIVE_STATS_SETTLE_MINUTES` | No | `15` | Minutes after a game goes final that live-stats keeps re-reading its box score; after that one stored read settles the game and later polls skip it |
| `LIVE_BOX_SCORE_WORKERS` | No | `8` | Box scores one live-stats run reads at a time; `1` reads them one after another |
| `LIVE_PLAYS_WORKERS` | No | `8` | Play-by-play files one read of the plays fetches at a time |
| `LIVE_PLAYS_TIMEOUT_SECONDS` | No | `8` | How long one of those files gets; a game that takes longer is asked for again on the next beat |
| `LIVE_PLAYS_VIA_PROXY` | No | `false` | Read the play-by-play files through `NBA_API_PROXY_URL` (paid by the GB: a full night is a few hundred MB) should cdn.nba.com turn Railway away |
| `NBA_CDN_KEEP_CONNECTIONS` | No | `true` | Read cdn.nba.com (the live scoreboard and box scores) over kept connections; `false` opens one per file |
| `RESEND_API_KEY` | No | — | Resend API key for lineup alert emails |
| `VAPID_PRIVATE_KEY` | No | — | Web push key (base64url P-256 scalar, the same on backend and data-platform); unset, alerts only email. The browser's public key is derived from it (`GET /v1/internal/notifications/push`) |
| `NOTIFICATION_FROM_EMAIL` | No | `alerts@courtvision.dev` | Sender address for alerts |
| `BACKEND_INTERNAL_URL` | No | — | Backend base URL for the lineup-alerts pipeline's `POST /v1/internal/jobs/lineup/evaluate` and the analyst's reads (`POST /v1/internal/jobs/analyst/read`) (both authenticated with `PIPELINE_API_TOKEN`). Unset → the pipeline logs `backend_not_configured` and evaluates nothing. Must be `http://*.railway.internal` on Railway: prod `http://backend.railway.internal:8080` (the Railway service is named `api`; its private domain is `backend`), staging `http://api-staging.railway.internal:8080` |
| `FEATURES_SERVER_ENDPOINT` | No | — | The features service, the only one that values the morning's standard boards (`POST /v1/boards/daily`, on the facts `services/board_facts.py` reads), the projections editor's ranks (`POST /v1/boards/standard`) and the move ledger's moves (`POST /v1/ledger/score`). Its pricing engine also builds each morning's live projection and the analyst's pair (`POST /v1/morning`), prices a note tried in the projections editor (`POST /v1/morning/try`) and works out the preseason projection from the inputs this platform sends it (`POST /v1/preseason`: the `cv-projection` pipeline, the projections editor's lines and its preview of an adjustment), all through `services/engine_client.py`. When it can't answer, the boards, ledger, live projection, analyst and cv-projection runs fail and the next one asks again; the editor's page and its previews answer 503 (with the engine up and only the valuation away, the page shows its lines without ranks). Must be `http://*.railway.internal` on Railway: prod `http://features.railway.internal:8080` (a reference to the api's) |
| `FEATURES_TOKEN` | No | — | The token the features service checks (`Authorization: Bearer`), the one the backend and gofer send it (a reference to the api's). Unset → no boards, no ranks and no ledger (those runs fail) |
| `RESTATE_INGRESS_URL` | No | — | Restate's ingress, where a change made by hand (a forced post-game run, a backfill, the dashboard's Reprice now) tells the durable flows to have the engine price again (`services/flows_client.py`). Unset → nothing is told, and Reprice now answers 503. Must be `http://*.railway.internal` on Railway: prod `http://restate.railway.internal:8080` |
| `METRICS_URL` | No | — | Where the metrics proxy ([moxie](https://github.com/court-vision/moxie)) is, for what this service measures about itself (`services/price_checks.py`). Unset, or without its token → nothing is kept or sent, and nothing else changes. On Railway a reference to moxie's private address |
| `METRICS_TOKEN` | No | — | The token the metrics proxy takes (a reference to moxie's) |
| `ANALYST_MAX_READS` | No | `20` | The most players the analyst reads in a run (the `analyst` pipeline, once a morning), the strongest reasons first; the rest wait for the next run. Only players the points board ranks in its top 200, or who already carry a note of the analyst's, are screened at all. The model, the prompt and the month's budget for reads are the backend's (`ANALYST_*` there) |
| `ANALYST_LIVE` | No | `true` | Whether the analyst's notes reach the projection and boards everybody sees (the Live rankings plan, step 5). `false` puts it back in shadow from the next run: its notes then move only a second projection and second boards, and the morning's projection is built without them |
| `BACKEND_TIMEOUT_SECONDS` | No | `45` | Read timeout per evaluate call (connect timeout is fixed at 5 s; no retry) |
| `OPS_ALERT_USER_IDS` | No | — | usr.users ids (comma-separated) who get ops alerts through the app: critical ones and their recoveries by push (email when no device takes it), warnings by email. Set on **production only**. See [Alerting](#alerting) |
| `RAILWAY_WEBHOOK_TOKEN` | No | — | Bearer token Railway's project webhook sends to `POST /v1/webhooks/railway`, and the only token that route takes (never the pipeline token). Unset → the route answers 503. Set on **production only**. See [Alerting](#alerting) |
| `ALERT_WEBHOOK_URL` | No | — | Discord (or Slack) incoming webhook for ops alerts (`#cv-alerts`). With neither this nor `OPS_ALERT_USER_IDS`, alerts are a no-op; set on **production only**. See [Alerting](#alerting) |
| `ALERT_WEBHOOK_FORMAT` | No | `discord` | `discord` (embeds) or `slack` (`{"text": ...}`) |
| `ALERTS_ENABLED` | No | `true` | `false` silences ops alerts (the owners and the webhook) |
| `ALERT_CRON_STREAK_THRESHOLDS` | No | see `core/settings.py` | JSON map: consecutive gofer failures before `cron_failure_streak` fires |
| `ALERT_CRON_STREAK_DEFAULT_THRESHOLD` | No | `2` | Threshold for jobs not in the map |
| `SENTRY_DSN` | No | — | Sentry DSN; unset → the SDK is not initialised |
| `SENTRY_ENVIRONMENT` | No | Railway environment name, else `development` | Sentry environment tag |
| `APP_VERSION` | No | — | Build identifier reported by `/health`, logs, alert footers and Sentry's release. The deploy workflow sets it (`railway variable set APP_VERSION=<sha7>`) before `railway up`; falls back to `RAILWAY_GIT_COMMIT_SHA[:7]`, then `dev` |
| `LOG_LEVEL` | No | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` |
| `LOG_FORMAT` | No | `json` | `json` (production) or `console` (development) |
| `SERVICE_NAME` | No | `court-vision-data-platform` | Appears in all log entries |
| `RETRY_MAX_ATTEMPTS` | No | `3` | Retry attempts for external API calls |
| `RETRY_BASE_DELAY` | No | `2.0` | Exponential backoff base (seconds) |
| `CIRCUIT_BREAKER_THRESHOLD` | No | `5` | Failures before circuit opens |
| `DEVELOPMENT_MODE` | No | `false` | Enables dev-mode shortcuts |
| `PRIVATE_PORT` | No | `8001` | Port for the private (internal) server |
| `PORT` | No | `8080` | Port for the public (dashboard) server |

## Running Locally

### Single server (development)

```bash
source .venv/bin/activate
uvicorn main:app --reload --host 0.0.0.0 --port 8001
```

API docs available at `http://localhost:8001/docs`.

### Both servers (matches production)

```bash
source .venv/bin/activate
./entrypoint.sh
```

This starts two Uvicorn processes:
- **Private** (`::8001`) — full app with all routes (pipeline triggers, live schedule, dashboard, quality)
- **Public** (`0.0.0.0:8080`) — dashboard and pipeline triggers only, no live route, no API docs and no `/openapi.json`. Its schema comes from `python scripts/export_openapi.py` (offline, no database), which is what the dashboard's types are generated from

### Dashboard (React app)

`dashboard/` is a Vite + React + TypeScript app styled with the frontend's own theme. It has no server of its own: `bun run build` writes static files to `dashboard/dist`, the Docker image builds them in a `bun` stage, and the public app serves them from `/`. Python stays the only thing that reads the database. Without a build, nothing is mounted and `/` answers with JSON, so the Python tests never need bun.

```bash
# terminal 1 — the API the app calls (8080 is the features service locally)
uvicorn main_public:app --port 8002

# terminal 2 — Vite on :5173, proxying /v1 to :8002, so one origin and no CORS
cd dashboard && bun install
VITE_DEV_TOKEN=<pipeline token> bun run dev    # the variable is optional: it skips the token prompt, dev only
```

| Command (in `dashboard/`) | What it does |
|---|---|
| `bun run build` | `tsc`, `vite build`, then `scripts/check-build.ts`, which fails the build when a desk theme listed in `themes.ts` has no token block in the CSS or the desk fonts are undefined (either paints the page wrong, with no error), or a dev token reached the bundle (the build sets `VITE_DEV_TOKEN` to a sentinel and looks for it) |
| `bun run test` | Unit tests for the pure logic (`src/lib`) and the pages, rendered to markup with no DOM. `bunfig.toml` preloads `src/test-setup.ts`, which turns each CSS module into a map from every class to its own name, so a test reads `class="row"` |
| `bun run take-look` | Downloads the frontend's look (see Look below). `dev`, `build`, `typecheck` and `test` do it first, so it is seldom run by hand |
| `bun run generate:api` | Writes `src/types/generated/api.ts` from the public app in this checkout, with [typestry](https://github.com/court-vision/typestry)'s generator |

**After changing a response model the dashboard reads**, run `bun run generate:api` in the same commit — CI's `dashboard` job runs it too and fails on a difference. No copy of the API itself is kept: the types are the only generated file.

Response models the dashboard consumes extend `schemas.common.ApiModel`, so fields with defaults are `required` in the schema and come out as `field: T | null` rather than `field?: T | null`.

**Pages.** Each page is a client-side route in `src/App.tsx`, a tab in `src/components/shell/nav.ts` (the number keys open them in order), and its own `/v1/dashboard/*` endpoint (but Messages, which reads GitHub), so a slow query on one page never slows another's poll:

| Route | Endpoint | What it shows |
|---|---|---|
| `/` Overview | `/status` (30 s), `/services` (60 s), `/scheduler?hours=` (only past 6 h) | Every pipeline by category with a Run button, the scheduler timeline, data quality, batch jobs, what is deployed. The timeline looks back 6 h, 24 h, 3 d or 7 d (`?scheduler=24h\|3d\|7d` in the URL); runs that land in the same column are drawn as one mark in the worst colour among them, so a night of 5-second polls stays readable and a failure still shows; such a mark opens onto its newest run (duration, HTTP status, and at 6 h the response body) and the runs in it that failed or were retried. Past 6 hours the columns are counted on the server |
| `/data` Data | `/freshness` (60 s) | Every table a pipeline writes (`PipelineConfig.target_table`): the date it runs through, its last write, and whether that is what the season expects. Nightly tables are judged against the schedule's game days (post-game tables through the last settled night, pre-game tables through the last day whose first tip-off has passed); live, scheduled and conditional writers are shown, not judged |
| `/projections` Projections | `/projections` (on open, after a write, on Refresh) | Court Vision's projection: every player's published line with our rank beside ESPN's, in points or 9-cat. A row opens onto the four lines it is built from, the versions of its adjustment, and the editor. An edit must be previewed (the line and the rank move) before it can be saved; a save republishes. Format, filter, sort, search and the open player are in the URL. Its second view (`?view=analyst`, reading `/projections/analyst` on open and on Refresh) is the analyst's morning, in shadow: each read with why the screen picked the player, what it came to, the note it left with the items it rests on and what it says against a note written by hand; the player on the live projection beside the second one; the widest moves between the two points boards; the morning's cost and the month against its cap. `?day=` picks an older morning and `?reads=changed\|trouble` narrows the reads; a name opens the player's row on his season note |
| `/model` Model | `/model/lines` (30 min), `/model/lines/nights/{date}`, `/model/lines/players/{id}` | What the pricing model projected each morning against what happened that night, in one view: pick a stat, a night or a player and the rest follows, and the address keeps the pick. The season's chart (projected, actual, a flag where the model changed, how much closer than the usual lines alone it has been over four weeks), who made the night's miss, and why a line says what it says: the steps it was built in, each with the adopted ideas behind it. Above it, what has been wrong with the model for weeks |
| `/model/chance` | `/model?days=&ahead=` (30 min), `/model/nights/{date}` | The chance to play, against how often those players played, and the tables: misses and leans by stat and by group, on lines told the same morning, a week or four weeks ahead, and one night's players with each price they had |
| `/model/ideas` | `/model/ideas` (30 min) | Everything tried on the pricing model over past seasons, held to the live model on one scoreboard: the new ideas, each live part taken away in turn, the ones that need building first, and what was tested before the scoreboard. A row opens onto its whole scoreboard and who it helps; the open one is in the URL (`?idea=`). Linked from the Model page |
| `/model/versions` | `/model/versions` (30 min), `/status` | The pricing model's numbers fitted again on every season stored. Which ones are in force, with **Go back**; a **Refit** button (the `model_refit` pipeline, which also runs by itself); and every refit with how it did against the version in force on seasons it had not seen, whether it passes, how far its trial on new games is, and **Adopt**, which puts one that passes live without the wait. A row opens onto its trial, its whole scoreboard and the numbers it moved; the open one is in the URL (`?version=`). Linked from the Model page |
| `/pipelines/:name` | `/pipelines/{name}/runs?limit=` (30 s) | One pipeline: what the registry says about it (trigger, cron job, gates, dependencies), a summary over its newest runs, a duration chart, and the runs with their errors. Linked from every Overview row; `?limit=50\|100\|200` is in the URL, so a page can be shared. Below the chart, the quality checks that judge what the pipeline writes, each with its newest result (read from `/quality`) |
| `/quality` | `/quality?limit=` (60 s) | Every data-quality check as it is defined (what it asserts, the table and pipelines it guards, its SQL) against its result in each of the newest runs: a checks × runs matrix that tells a failure new tonight from one a week old. `?limit=20\|50\|100` is in the URL |
| `/quality/runs/:runId` | `/quality/runs/{run_id}` | One run: every check's outcome, failures first and opened, each with its definition and, for a consistency check, the offending rows it kept; a check removed from the code since keeps its result. Older / Newer step through runs |
| `/messages` Messages | none: the type registry on GitHub, read by the browser (on open, and with R) | Every message that crosses a service: a drawing of who talks to whom, each contract with its readers, the commit each pins and what that has missed, and every message and call, by contract, program or search (`?doc=`, `?who=`, `?view=calls`, `?q=`). Nothing of it is kept here. The contracts and the table of who may read them come from [typestry](https://github.com/court-vision/typestry)'s `catalog/`, and which messages a reader uses from what its CI found in its code (`uses/` there), so a new contract or reader shows without a deploy. The registry is public and is never sent the pipeline token (`src/lib/registry.ts`) |
| `/messages/:document/:name`, `/messages/:document/calls/*` | the same | One message: its fields, words or cases, who sends it and who reads it, in which calls, and which of its fields are new since a reader's pin. One call: its address, or that it is a command, who makes it, and what it takes and answers written out |
| `/metrics` Metrics | `/metrics?window=` (60 s) | What our services measure about themselves, sent through [moxie](https://github.com/court-vision/moxie): the alerts open now with what to do about each, those that closed in the window, and one row for each metric with how its points ended by day. `?window=7d\|90d` is in the URL (30 days without it) |
| `/metrics/:service/:name` | `/metrics/one?service=&name=&window=&outcome=` (60 s) | One metric: when it becomes an alert, its points by day and by subject, the reasons the others gave, and its newest points with their labels. `?window=` and `?show=failed\|refused\|ok` are in the URL |

**Look.** The dashboard is built like one of the frontend's desks: the same bar (the scoreboard logo in the theme's colors with COURTVISION, the pages as tabs, refresh, the theme picker), the same status line (keys, and what each service is running), the same twelve themes in light/dark pairs (Neutral first and the default, the logo's black, white and gray; T swaps a theme for its pair; Harvest and Hearth bring their fall leaves, Peppermint and Evergreen their Christmas trim: lights under the bar, snow, trees and presents above the status line) and the same type (Geist, Geist Mono, the Chakra Petch wordmark, and the faces Chalk, Blacktop, Harvest, Hearth, Peppermint and Evergreen set; the Christmas pair also sets a display face, Berkshire Swash, for the tabs and a page's title, and the Neutral pair sets Chakra Petch). The token page (no token yet) wears the neutral logo, as the frontend's sign-in does. Pages are made from `src/components/blocks.tsx` (head, stat tiles, ruled blocks, chips, rails, popovers) styled by CSS modules in the desk tokens; Tailwind is there for its preflight only, as in the frontend.

Nothing of the look is kept here. `dashboard/scripts/take-look.ts` downloads the frontend's own files at the commit it names, into `dashboard/src/from-frontend/` (git ignores it): the stylesheet with the tokens and the shared primitives, the theme list, the logo, the fall leaves and the tooltip. `bun run dev`, `build`, `typecheck` and `test` run it first, and it downloads nothing while the folder already holds that commit; a bare `bun test src` needs one of those to have run. To take a newer look, set `COMMIT` there to a newer commit of [the frontend](https://github.com/court-vision/frontend). A theme's face is an @fontsource package named in `src/index.css` and imported in `src/main.tsx`, where the frontend's `fonts.ts` uses next/font (the build check fails on a face the stylesheet uses and `index.css` does not name).

The rest of `src/desk/` (frame, theme store, picker, Christmas trim) is this dashboard's own, since the frontend's use Next.js and zustand.

**Tooltips.** A tooltip is a plain `title`, as in the frontend: the one `<Tooltip>` in `DeskFrame` shows it in the theme's own box and keeps the browser's away. An SVG shape has no `title` attribute, so it says it in `data-tip`.

### Running Tests

```bash
source .venv/bin/activate
pytest                        # Run all tests
pytest tests/pipelines/       # Run pipeline tests only
pytest --cov=pipelines        # With coverage
pyright                       # What is sent to the features service and read from it
./run_tests.sh                # If the script exists
```

## API Endpoints

All `/v1/internal/*` endpoints require the `Authorization: Bearer <PIPELINE_API_TOKEN>` header.

### Pipeline Triggers

| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/internal/pipelines/` | List all registered pipelines |
| `POST` | `/v1/internal/pipelines/all` | Fire-and-forget: run all non-SCHEDULED pipelines, return job ID |
| `POST` | `/v1/internal/pipelines/post-game` | Run the `POST_GAME` pipelines by hand: `?force=true` for tonight, `?date=` for a backfill. A game night runs them through `/v1/internal/flows/nights/{night}/look` (Durable flows, below) |
| `POST` | `/v1/internal/pipelines/pre-game` | Run all `PRE_GAME` pipelines (before tip-off) |
| `POST` | `/v1/internal/pipelines/live-stats` | Run the `LIVE` pipeline once; answers with the night's sheet and the games whose plays are due, `plays_due` (`schemas/live_stats.py`, part of this service's contract) |
| `POST` | `/v1/internal/pipelines/daily-player-stats` | Individual: player game stats |
| `POST` | `/v1/internal/pipelines/cumulative-player-stats` | Individual: season totals |
| `POST` | `/v1/internal/pipelines/player-advanced-stats` | Individual: advanced metrics |
| `POST` | `/v1/internal/pipelines/player-ownership` | Individual: ESPN ownership % |
| `POST` | `/v1/internal/pipelines/player-rolling-stats` | Individual: rolling averages |
| `POST` | `/v1/internal/pipelines/team-stats` | Individual: team-level stats |
| `POST` | `/v1/internal/pipelines/game-schedule` | Individual: NBA game schedule |
| `POST` | `/v1/internal/pipelines/game-start-times` | Individual: game tip-off times from the NBA schedule feed. `?source=cdn` (default; falls back to `static/schedule_raw{YYYY}-{YYYY+1}.json`) or `?source=static`; `?include_preseason=true` is honoured only with `DEVELOPMENT_MODE=true`. Fired weekly by gofer's `schedule-sync` job |
| `POST` | `/v1/internal/pipelines/daily-matchup-scores` | Individual: ESPN matchup scores |
| `POST` | `/v1/internal/pipelines/lineup-alerts` | Individual: email lineup alerts |
| `POST` | `/v1/internal/pipelines/player-profiles` | Individual: player profile data |
| `POST` | `/v1/internal/pipelines/preseason-market` | ESPN's draft ranks, ADP and projections for the coming season (Aug 15 – Oct 31). The trigger runs a chain: `player-profiles` first (new players need their `nba.players` row before the snapshot can attach ESPN's line to them), then `preseason-market`, then `cv-projection`; each runs whatever the previous one did. Run daily by the Calendar flow's `preseason-market` job (Durable flows, below) |
| `POST` | `/v1/internal/pipelines/cv-projection` | Court Vision's own projection (`nba.player_projections`, `source='cv'`): three seasons of history, ESPN's line, the curated adjustments. The pricing engine in the features service works every line out (`POST /v1/preseason`, asked through `services/engine_client.py`; step 6b of "Facts in Python, processing in Rust"): this pipeline reads the inputs (`services/projection_inputs.py`), sends them with the fitted coefficients (`static/cv_projection_coefficients.json`), and stores the published lines under its own run. There is no Python build behind it: when the engine can't answer, or answers with anything but every player in the league (projected or named as having nothing to project from), the run fails and the snapshot published before stands. Same window as preseason-market; `?force=true` runs outside it. Also run by the projections editor after every save |
| `POST` | `/v1/internal/pipelines/injury-report-history` | The NBA's 5:30 PM ET injury report of every day of a regular season with a game, and of the day before (no playoffs), from the league's own archive (`nba.injury_reports`, `nba.injury_report_lines`): who was listed as what, back to 2019-20. The pricing engine's replay reads it (features `engine/src/replay/`); no price does. Manual: with no `?seasons=2024-25` it loads every season, in about ten minutes, and it is run again after each season. A day that is stored is not read again unless `?force=true` (but for one the reader could not read), so a run that stopped is finished by the next, and a report read once stays when a later read finds nothing |
| `POST` | `/v1/internal/pipelines/season-history` | One row per player per season in `nba.player_history`, what the projection is built from. Manual: repeat `?seasons=2012-13&seasons=2013-14…` to backfill; with none, the season just finished |
| `POST` | `/v1/internal/pipelines/live-projection` | The live projection (`nba.player_projections`, `source='cv_live'`): every player's line for each game his team has left, repriced each morning of the season in three parts (what he does per minute, his minutes by who is out around him and how close each plays to his position, his newest games counting for more in the games just ahead, fewer of them in his first games back from an absence, the chance he plays each game: by how many he has just missed, how far down the bench he is, whether it is the second night of a back-to-back, and what the injury feed says of that game and no other). One row per player a day: his rest-of-season line, the games he is expected to play from here, and in `raw` the timeline and his per-minute lines (`rates` over the rest of the season and, when the coefficients have near rates, `near.rates` for what he does now) that price any window of days. The pricing engine in the features service works every number out (`POST /v1/morning`, asked through `services/engine_client.py`; step 6a of "Facts in Python, processing in Rust"): this pipeline decides when a morning may be built, asks for it, and stores the engine's rows under its own run. There is no Python build behind it: when the engine can't answer, or answers with anything but the whole morning asked for, the run fails, nothing is replaced, and the next tick asks again. No cron job of its own: the `daily-rankings` trigger runs it first. It reads the season's notes with the feed (`scope='season'` rows of `nba.projection_adjustments`, written in the projections editor): a note's return date is believed over the feed's, its minutes and usage replace the model's for as long as it holds, and a note past its review date is not applied. Keeps the day's snapshot once stored and waits (until 10 AM ET) for last night's box scores from the night's batch (lines the live run wrote at each final do not count); a game of the day already final (its lines in) counts as played, and its teams' games ahead start the next day; `?force=true` rebuilds it, and so does saving a note. Coefficients: `static/live_projection_coefficients.json`, refitted and backtested offline by `scripts/fit_live_projection.py` on the Python copy of the model in `fits/` (`--position-lift-only` refits the position lift alone, `--chances-only --reports DIR` how sure a chance to play may be, second nights of back-to-backs included, off past seasons' injury reports, `--returns-only` the minutes of a player's first games back); the engine builds on its own bundled copy of the file, or on the refit of it that is adopted (`model-refit` below). The scripts and the Python copy fitted that file and go once the engine's own refits have run |
| `POST` | `/v1/internal/pipelines/daily-rankings` | The morning's chain: `live-projection`, then Court Vision's two standard boards (points and 9-cat, built by the backend on that projection) and ESPN's ranks that morning into `nba.daily_rankings`, one row per player per board per source per day. Once both are stored it starts the `analyst` and `model-score` in the background. Each day's run is the Morning flow's (`/v1/internal/flows/mornings/{day}/look`, below); this route skips outside the regular season and once the day is stored, and waits (until 10 AM ET) for last night's box scores, for the season-stats batch that writes them to finish, and for the projection. `?force=true` rebuilds today's rows. No `?date`: a past morning's board cannot be rebuilt, and a run between midnight and 3 AM ET, while the backend is still on yesterday, stores nothing |
| `POST` | `/v1/internal/pipelines/analyst` | The analyst: reads the stored news about a short list of players (picked by fixed rules: a note of its own due, a status change, a new injury, availability, lineup or transaction item, a prominent teammate out or back, minutes far from the projection's, the day's widest gaps against ESPN's rank), one call to the backend per player, which owns the model and the month's budget. A proposal that cites no stored item or sits outside its bounds is refused; one that passes becomes the analyst's note (`scope='analyst'` in `nba.projection_adjustments`), and every read is logged in `nba.analyst_reads`. Then the morning's projection is built again with those notes applied and the backend's boards are built on it. The pricing engine builds both the morning the screen reads against (asked before the reads, so a morning it can't build costs none of them) and the pair stored after them (`POST /v1/morning`); when it can't answer, the run fails, the day's projection stays as it was, and the next tick takes it up without asking for a read again. What the rules and a read's packet say of the season (what a player usually plays, his last five games' minutes, how many of his team's games he has missed in a row, his team's regulars, the games it has left) is the engine's own reading, which comes with that first morning (`"reading": true`; step 6c of "Facts in Python, processing in Rust"): no model runs in this service, and a morning whose reading is missing, contradicts itself (a regular listed twice or at odds with his own record, a player expected to play for a team with no game left) or leaves a projected player out is no morning. Live (`ANALYST_LIVE`, the default) they replace the day's own (`source='cv_live'`, boards `source='cv'`), so a note counts from the morning it is written, and the same morning without the notes is kept beside them (`source='cv_live_shadow'`, kept a week; boards `source='cv_plain'`). With `ANALYST_LIVE=false` it is in shadow: the projection with the notes is the one kept beside (`cv_live_shadow`, boards `cv_shadow`), the live projection reads the `season` scope alone and nothing a user sees reads any of it. Either way a note written by hand wins wherever a player has both. No cron job of its own: the `daily-rankings` trigger starts it in the background once the day's projection and boards are stored, and again on each later tick until a run has succeeded. A player whose facts are the ones his last read saw is not read again. Returns at once; `?wait=true` waits for the run |
| `POST` | `/v1/internal/pipelines/model-score` | How the pricing model did (`nba.model_scores`): every night of the season with stored `cv_live` rows and no score yet, and the last three days' again while the NBA still corrects them, judged on the lines of its own morning, of the week before's and of the one four weeks before. A night counts once the box-score batch has written every game of it, or after three days on the games it has. This reads the facts (the stored rows, the box scores, ages, each player's average so far); the pricing engine prices the rows and adds up the misses (`POST /v1/morning/score`). The morning's own lines are also kept whole, a player a night, with what he did and what each step of the model made of him (`nba.night_lines`); nights stored before the steps were are filled in after the run, oldest first. No price depends on it. No cron job of its own: the `daily-rankings` trigger starts it in the background once the day's boards are stored, and a morning that failed is made up by the next. `?force=true` scores the season again |
| `POST` | `/v1/internal/pipelines/model-refit` | The pricing model's 140 or so fitted numbers, fitted again on every season stored since 2019-20 (`nba.model_versions`). The pricing engine does the work (`POST /v1/refit`): it fits them all, prices each season again on numbers fitted without it, and holds that to the version in force on the Ideas page's scoreboard. No price changes: one that passes is tried on new games first (`model-trial`), and one that does not is never priced from. It starts by itself after the morning's scores, when the engine carries a file nobody refitted, 28 scored nights after the newest refit, or 14 when something has been wrong with the lines for weeks (`services/model_tuning.py`), and from the Refits page. A few minutes, and the run fails with nothing stored while the engine is at another refit |
| `POST` | `/v1/internal/pipelines/model-trial` | The newest refit that passed, beside the numbers in force on the nights since it was made, which neither had seen (`POST /v1/refit/trial`: both price the mornings as they were saved, and are scored on what happened). After seven nights it is adopted, the engine is poked and the owners get one email; or its points, minutes or chances were worse by 0.2% or more and by twice what luck does, and it never goes live. It starts by itself after the morning's scores, on each morning with a night to try. Adopting another version by hand, or going back from the one in force, ends it for good |

All individual trigger endpoints accept an optional `?date=YYYY-MM-DD` query param for backfills. The season dashboards (`cumulative-player-stats`, `team-stats`, and the post-game batch that runs them) have no as-of date: a backfill writes the API's totals as they stand under the date given. Run one before the day's first tip-off, not while games are being played, or the old date's rows carry tonight's early games.

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/pipelines/deploy` | Nightly production deploy: GitHub `repository_dispatch` (`nightly-deploy`) to the backend and data-platform repos. `?service=backend\|data_platform` limits it to one; `?source=manual` (dashboard) self-records the run in `nba.cron_job_runs`. Answers **502** `{"status":"error","error_code":"DEPLOY_DISPATCH_FAILED","data":{...}}` when any dispatch fails (so gofer records a failure) and posts a `deploy_dispatch_failed` alert |

### Durable flows

What a game night, a morning and the calendar do is run by objects of gofer's `flows` service on Restate (Backboard row `restate-flows`). Each asks a step route here what there is to do now; a look does **one** thing (runs one pipeline, say) and answers when to look next, what it sets the time of, and whether the pricing engine should price again. A pipeline run from its own route is no flow's, so the route pokes the engine when it wrote what the engine reads (`services/flows_client.py`). The messages are in `schemas/flows.py`, part of this service's contract.

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/flows/nights/{night}/look` | A game night: the next `POST_GAME` pipeline that is due, or the time one is, or the night's close with its sweep (`services/night_flow.py`). First asked when live stats says the night is over, and at the window's estimated opening if it never does |
| `POST` | `/v1/internal/flows/mornings/{day}/look` | A day's rankings: the projection and boards, then the scores of the nights since, then the analyst (`services/morning_flow.py`). First asked at the day turn, and again when the night's game logs are stored |
| `POST` | `/v1/internal/flows/calendar/{job}/look` | `day-turn` (3:05 AM ET: the engine prices the new day, and the day's morning and night get their times), `data-quality` (7 AM ET), `preseason-market`, `playoffs` (`services/calendar_flow.py`), and `pre-game`: one automation (daily actions, then lineup alerts) on the teams it is due on, eight a look, and the time the next team is due (`services/pre_game_flow.py`) |
| `POST` | `/v1/internal/flows/sources/{source}/look` | An outside source on gofer's beat (`availability`, `news`, `profiles`, `schedule`): its pipeline runs, and the answer is everything in the tables that changed since the last look, whoever wrote it (live stats, a news claim, a run by hand): whether the engine prices again, the late scratches, what Dime's teams hear, the news reader's time, and after a moved game all that a tip-off times. The answer's `mark` says how far it has passed on, and comes back with the next look (`services/source_flow.py`) |
| `POST` | `/v1/internal/flows/leagues/{league}/look` | A fantasy league that somebody here has a team in, by its id: ESPN is asked whether it has changed since our copy of it (nearly always an empty answer), and what has is stored: one read for every team in the league (`usr.league_copies`, and each fantasy day's rosters in `usr.league_copy_days`). The answer says when to ask again: in seconds while somebody has the league open. Every half hour a day of the copy is held against a live read, and a difference is logged as `league_copy_off` (`services/league_flow.py`, `services/league_copy.py`) |
| `POST` | `/v1/internal/flows/news-reader/look` | One run of the news-claims reader, and its next look while it left work (`services/news_reader_flow.py`) |
| `POST` | `/v1/internal/flows/timers` | Every time that is set, read from the database: the flows service asks when it starts and sets the ones it doesn't hold (`services/flow_timers.py`) |
| `POST` | `/v1/internal/engine/reprice` | Have the pricing engine price again, for a change made by hand in the database: the Model page's Reprice now |

### Cron Job Runs

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/cron/job-runs` | Ingest one gofer execution report (fires `cron_failure_streak` / recovered alerts) |
| `GET` | `/v1/internal/cron/job-runs` | Recent runs for the dashboard timeline (`?limit`, `?job_name`) |

### Background Job Status

| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/internal/pipelines/jobs` | List recent background jobs (from `/all`) |
| `GET` | `/v1/internal/pipelines/jobs/{job_id}` | Get status and per-pipeline results for a job |

### Live Schedule (no auth)

| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/live/schedule/today` | First tip-off time for today; used by gofer live loop to compute sleep time |

### Dashboard

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/` and any path outside `/v1`, `/assets` | None | The React dashboard (public port only; `core/spa.py`). Client-side routes all get `index.html` |
| `GET` | `/assets/*` | None | Its content-hashed bundles and fonts, cached as immutable |
| `GET` | `/v1/dashboard` | None | Redirects to `/`, where the Jinja dashboard used to be |
| `GET` | `/v1/dashboard/status` | Token | Pipeline health, cron runs, quality runs, batch jobs |
| `GET` | `/v1/dashboard/services` | Token | Running version, environment and uptime of this service and the backend |
| `GET` | `/v1/dashboard/freshness` | Token | What date each pipeline's table runs through, when it was last written, and a verdict (`fresh`, `stale`, `idle`, `empty`, `unjudged`, `error`) against the game days in `nba.games` — the schedule, never the results, so a failed batch cannot move its own mark (`services/freshness_service.py`) |
| `GET` | `/v1/dashboard/projections` | Token | Every projected player: the statistical line, ESPN's, the blend and the final line, his live adjustment, and where the final line ranks in standard points and standard 9-cat beside ESPN's ranks. The pricing engine works the lines out from the pipeline's own inputs (`POST /v1/preseason`), so the page reflects a save at once; `unpublished` counts the players the published snapshot has not caught up with. 503 when the engine can't be asked. In season each row also carries `live` (his line in this morning's live projection) and `note` (his live season note, with how it stands today) |
| `POST` | `/v1/dashboard/projections/preview` | Token | One player's final line and ranks under a proposed adjustment (or with none). Writes nothing. The pricing engine works out both leagues, as it stands and with the change in place; 503 when it can't be asked |
| `PUT` | `/v1/dashboard/projections/{player_id}/adjustment` | Token | Save a new version of the player's adjustment (the old one is kept, superseded), then run `cv-projection` |
| `DELETE` | `/v1/dashboard/projections/{player_id}/adjustment` | Token | Retire the live adjustment (kept, marked retired), then run `cv-projection`. 404 when there is none |
| `GET` | `/v1/dashboard/projections/{player_id}/adjustments` | Token | Every version of the player's adjustment and of his season note this season, newest first |
| `POST` | `/v1/dashboard/projections/note/preview` | Token | One player's live projection this morning as it stands and under a proposed season note (or with none): his line, the games he is expected to play from here, and the stretches they are averaged over. A line, not a rank. Writes nothing. The pricing engine prices both sides (`POST /v1/morning/try`); 503 when it can't be asked, 404 for a player the live projection does not carry |
| `PUT` | `/v1/dashboard/projections/{player_id}/note` | Token | Save a new version of the player's season note (a return date or a season written off; minutes and usage that hold through a date or until a teammate plays; evidence, confidence, a review date, two weeks on by default). His preseason adjustment is not touched. Then run `live-projection` forced, so the day's snapshot is rebuilt with it |
| `DELETE` | `/v1/dashboard/projections/{player_id}/note` | Token | Retire the live season note (kept, marked retired), then rebuild the day's live projection. 404 when there is none |
| `GET` | `/v1/dashboard/projections/{player_id}/news` | Token | The player's stored news of the last three weeks, newest first: what a season note can cite as evidence |
| `GET` | `/v1/dashboard/projections/analyst` | Token | The analyst's morning digest (`?day=`, the newest morning with reads when omitted): every read with why the player was picked, what it came to, the note it left and the items it rests on, what it says against a note written by hand, the player without the analyst's notes beside the same player with them (`in_shadow` says which of the two everybody saw that morning), the widest moves between the two points boards, and the month's spend on reads from the backend's ledger. Runs nothing |
| `GET` | `/v1/dashboard/model` | Token | How far off the pricing model's lines were over the last `?days=` (the season when omitted), on lines stored `?ahead=` 0, 7 or 28 days before each night: points, minutes and every stat, whether they ran high or low and how much of that luck could be, how often players given each chance to play did, the same by group, night by night, and what has been wrong for long enough to call out (`services/model_scores.py`) |
| `GET` | `/v1/dashboard/model/nights/{game_date}` | Token | One night, player by player: every price his game had that day (`nba.night_prices`; the morning's stored line alone for a night whose prices were not kept) and what he did, the widest miss of the last price first. 404 for a night with no score |
| `GET` | `/v1/dashboard/model/lines` | Token | Projected against actual (`services/model_lines.py`): every scored night of the season, summed over the players who played, for fantasy points, minutes and every stat; the same after each step the engine builds a line in, with the ideas behind the step; and what went live in the model between two nights |
| `GET` | `/v1/dashboard/model/lines/nights/{game_date}` | Token | The same for one night, player by player (`nba.night_lines`). 404 for a night with none |
| `GET` | `/v1/dashboard/model/lines/players/{player_id}` | Token | And for one player's nights this season. 404 for a player with none |
| `GET` | `/v1/dashboard/model/ideas` | Token | What has been tried on the pricing model: every idea with its runs on past seasons, each held to the model that was live, on one scoreboard, and what was measured before there was one. The engine's build carries the list and the log (`POST /v1/experiments`, the features repo's `engine/experiments/`), so nothing is stored here (`services/model_ideas.py`). 503 when the engine can't be asked |
| `GET` | `/v1/dashboard/model/versions` | Token | Every refit of the pricing model's numbers (`nba.model_versions`, `services/model_versions.py`): how it did against the version in force when it was fitted, what it moved, whether it passes, and which one the engine prices from now, and how the one on trial is doing on new games. A refit counts only for the file of numbers the engine's build carries, which the engine is asked for: 503 when it can't be |
| `POST` | `/v1/dashboard/model/versions/{id}/adopt` | Token | Have the engine price from that version, and tell it to price again. 404 for one there is none of; 409 for one that does not pass, one that did harm on new games, one of an older model, and the one in force |
| `POST` | `/v1/dashboard/model/versions/{id}/drop` | Token | Go back from the version in force to the one adopted before it, or to the numbers the engine was built with. 409 when it is not the one in force |
| `GET` | `/v1/dashboard/metrics` | Token | Every metric a service has said it measures, how its points ended on each day of the `?window=` (`7d`, `30d`, `90d`; default 30), typical and slow values, and the alerts open or closed in it (`services/metrics_service.py`). Days are UTC. Reads moxie's tables (`ops.metric*`, `ops.alerts`) and writes nothing; `available` is false until the backend's migration has made them |
| `GET` | `/v1/dashboard/metrics/one` | Token | One metric of `?service=` and `?name=` over the `?window=`: the same by day and by subject, why points went wrong, and its newest 100 points, all or only those of one `?outcome=` |
| `GET` | `/v1/dashboard/pipelines/{name}/runs` | Token | One pipeline's registry config and its newest runs (`?limit=`, 1–200, default 50) with a summary over that window; only `last_success_at` is all-time. A row left `running` past the two-hour cutoff of `PipelineRun.is_running` has the status `stuck`. 404 for a name not in the registry |
| `GET` | `/v1/dashboard/scheduler` | Token | gofer job runs over the last `?hours=` (1–168, default 24), newest first, without response bodies. Up to 6 hours: every run, at most 8,000, with `truncated` saying the window held more. Past 6 hours (the Overview's 24 hours, 3 and 7 days) the runs are counted, not carried (gofer reports about 10,000 on a game night: live-stats every 5 s while a game is on): `buckets` holds each job's count per timeline column (the window in 96, `bucket_seconds` wide), and `runs` only each column's newest run and its newest 5 that failed or were retried, so a week is about 90 KB. The status payload keeps carrying the last 6 hours with bodies |
| `GET` | `/v1/dashboard/quality` | Token | The check catalogue (`name`, `severity`, `group`, `table`, `against`, `pipelines`, `failure_message`, `sql`) with each check's result in the newest runs (`?limit=`, 1–100, default 20), aligned with `runs` |
| `GET` | `/v1/dashboard/quality/runs/{run_id}` | Token | One run's outcomes, errors and failures first, each with its definition (`null` once the check is gone from the code), and the ids of the runs before and after. 404 for an unknown or malformed id |

### Live plays

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/live-plays` | Read the play-by-play of the games named (`{"game_date", "games"}`), keep it (`nba.game_plays`, `services/game_plays.py`), and answer what changed since the last read: new plays, corrected ones and the ones the NBA took back, each game under the revision it leads to (`schemas/live_plays.py`, part of this service's contract). gofer asks for the games a live-stats answer named in `plays_due`, beside that call's own beat, and hands the changes to the live wire. `plays_due` names at most 6 games a look, in turn, and none for a while after the NBA refused a read (15 s, doubling to 10 min): the live box scores come from the same server and go first. A game whose file can't be read is named in `unread`; the status is `error` only when that is all of them |

After a night the `game-plays` pipeline reads each of its finals again for the NBA's corrections (and after the next two nights with games), and fills in any finished game of the season whose plays are missing or stop short.

### Night prices

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/night-prices` | Keep what the pricing engine says now of tonight's games (`nba.night_prices`, `services/night_prices.py`): each player's first price of the day, then each one a point or 5% of chance away from the last one kept, until his game tips off. gofer calls it after every `engine-rerun` that published new prices. Nothing is asked of the engine before the morning's projection is stored; once every game of the day has begun the answer carries `rest_until`, when the next day begins, and gofer does not call before then. 503 when the engine did not answer |

### Data Quality

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/quality/run` | Run SQL data quality checks |
| `GET` | `/v1/internal/quality/runs` | List recent quality runs |
| `GET` | `/v1/internal/quality/runs/{run_id}` | Get details for a specific quality run |

Three groups of checks run together, one scalar query each (`0` rows offending passes):

| Group | What it asserts | Severity |
|---|---|---|
| Structural | One table at a time: required fields, references, ranges | Mostly critical (a critical failure alerts) |
| Consistency | One table held against another, over the last 7 game nights that are due (a night is due once its 6 AM ET deadline has passed): season totals and rolling averages against the game log, team records and game scores against the schedule, live players against settled game rows. `services/consistency_checks.py` | All warning until they have run against a live season |
| Timing | Each pipeline ran when a run was due: the pre-game, live and post-game batches for the last due night (the consistency checks' night) when it had games, and nothing when it had none, however recent the last night with games; a pipeline on a daily or faster cron job in the last 24 hours. No check for one nothing schedules (`season_history`, `injury_report_history`), one that runs only when the nights call for it (`model_refit`, `model_trial`), or a weekly one (`game_start_times`). Scheduled pickups, Dime's asks and Dime's check-ins run on the backend, so gofer's failure-streak alert watches them | Warning |

A failed consistency check keeps its first 5 offending rows in `details.sample`, so the run page can say which player and which night. Facts about one night (a score, a game link) stay failing until repaired or 7 days old; running totals (season stats, team records, rolling averages) are judged on their newest row, so last night's lag is red this morning and gone once the table catches up. To replay them over past nights, build them with a pinned window: `build_consistency_checks(through=date(2026, 4, 12))`.

A game night's rows in `nba.games` that are not final are reported by two checks: `games_final_after_game_night` for the regular season and `games_outside_regular_season_final_after_game_night` for the play-in, the playoffs and the Cup final. The nightly `game_schedule` pipeline fetches regular-season results only, so the second is expected to be red through the postseason (those rows wait for Monday's `schedule-sync`) until that pipeline fetches the rest; kept apart, it does not bury a regular-season miss.

### Webhooks (public port)

| Method | Path | Auth | Description |
|---|---|---|---|
| `POST` | `/v1/webhooks/railway` | `RAILWAY_WEBHOOK_TOKEN` (a custom header on Railway's webhook) | Railway's project webhook: a deploy that failed, crashed or ran out of memory is a critical ops alert. Answers without a database connection. See [Alerting](#alerting) |

### Health

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | Service info |
| `GET` | `/ping` | Liveness only (static; never touches the database) |
| `GET` | `/health` | Readiness: `200 {"status":"ok",...}` or `503 {"status":"degraded",...}` with `service`, `version`, `environment`, `uptime_s` and `checks` (`database` gates; `calendar` is informational; the public port adds `private_server`, which also gates). A 503 posts a `health_degraded` alert (30 min dedupe per process). Railway, Better Stack and CI assert `.status == "ok"` |

## Pipeline Architecture

### Execution Model

Every pipeline extends `BasePipeline` and implements a single `execute(ctx)` method. The base class handles everything else:

1. **`pipeline.run()`** — async entry point; delegates to `asyncio.to_thread(_run_sync)` so blocking I/O never stalls the event loop
2. **`_run_sync()`** — opens a thread-local DB connection, takes the execution lock, instantiates a `PipelineContext`, calls the lifecycle hooks, releases and closes
3. **`execute(ctx)`** — the pipeline's logic: fetch from external APIs, transform, upsert to PostgreSQL

### Execution Locks

A pipeline runs once at a time, guaranteed by a PostgreSQL **advisory lock** keyed on its name (`core/locks.py`), held for the duration of the run.

The endpoints' `PipelineRun.is_running()` check is the cheap filter — it stops the dispatcher spawning work already in flight — but it reads and then acts, so two triggers 200 ms apart both pass it. `pg_try_advisory_lock` makes the check and the acquire one operation, and it never waits: a losing trigger returns at once with `status: skipped`, writes no `pipeline_run` row and raises no alert. `allow_concurrent=True` in `PipelineConfig` opts out.

The lock is session-scoped (a run takes minutes; a transaction that long would pin a snapshot), so it is released in a `finally` — and if that release itself fails, the connection is dropped rather than returned to the pool, because ending the session is what frees the lock server-side. Covered by `tests/integration/test_pipeline_locks.py`, which contends a real second session.

```python
class MyPipeline(BasePipeline):
    config = PipelineConfig(
        name="my_pipeline",
        display_name="My Pipeline",
        description="Fetches X and writes to Y",
        target_table="nba.my_table",
        category=PipelineCategory.POST_GAME,
    )

    def execute(self, ctx: PipelineContext) -> None:
        data = fetch_from_somewhere()
        ctx.increment_records(len(data))
        upsert_to_db(data)
```

### Pipeline Categories

| Category | Trigger | Gofer job |
|---|---|---|
| `POST_GAME` | Once every game is final and stored, then as ESPN's batch lands (to ~4:30 AM ET) | the Night flow (reported as `post-game`) |
| `PRE_GAME` | ~150 min before first tip-off | `JOB=trigger` (pre-game) |
| `LIVE` | Every 30s during active game windows | `JOB=loop` (live) |
| `SCHEDULED` | Fixed Railway cron, each has its own service | varies |

### Self-Gating

Category endpoints self-gate — the service decides whether work is needed. The decisions are pure functions in `pipelines/gates.py`, each returning a stable reason slug that is logged, stored in `nba.pipeline_batches.reason`, and asserted on in tests.

- **pre-game**: checks that current time is within the configured window before tip-off
- **post-game**: one pipeline a look, each once a night, once all games are final (or the window has opened) and, for the ESPN-gated ones, once ESPN's batch has landed; the look at the window's close sweeps the night and alerts on anything that never ran
- **live-stats**: checks NBA game schedule; answers `quiet: true` when no game is on, and gofer then asks every 15 s instead of every 5. Each game's clock, period, status and score come from its live box score, read in the same run (the scoreboard file moves about once in ten minutes; it lists the games and stands in for a box score that cannot be read). The box scores are read together and a game is written in three statements. A game whose final box score is stored (`stored_final_games` in `pipelines/live_game_stats.py`: read by a successful run `LIVE_STATS_SETTLE_MINUTES` after it went final, no row still live) is skipped; when every game of the night is (each game in `nba.games` for the date, or on the scoreboard when that has none, and each a run's scoreboard listed), the endpoint answers `quiet: true` without running the pipeline. A final box score also goes into the game log (`nba.player_game_stats`, under the live run) the moment it is final, and the answer's `night.lines_at` moves on it (gofer sends that to the Night flow, which has the pricing engine price again), so the engine prices the game as played right away: an unchanged re-read writes nothing, and a line the night's box-score batch stored is never written over, the game's or one of its date stored with no game (the rows are locked for the write, and a new line gives way to one written first; the batch stores the NBA's game log over the live lines). Its lines follow the game log's rule on who played: a player the box score marks as played with no time on the clock (on for a dead ball) is in, with `min` 0. The live projection's morning build still waits for that batch: a game whose every line the live run wrote does not count as in (`live_written_games`). Once a game of the day is over, its teams' players read their availability verdicts as the next day will (`known_absences`'s `turned`, in lockstep with the engine), so a verdict the NBA's report already wrote for tomorrow's game counts over tonight's

#### The ESPN batch gate

`espn_gated=True` pipelines (only `daily_matchup_scores`) wait for ESPN's nightly batch to land, which is `status.latestScoringPeriod` moving past the watermark on our newest stored snapshot. Specifically:

| Situation | Decision |
|---|---|
| Any ESPN team's stored watermark is behind ESPN's period, or has no row in ESPN's current matchup period | run (`period_advanced`) |
| Every team's watermark already covers ESPN's period | skip (`period_unchanged`) |
| ESPN unreachable, before 02:30 CST | skip (`espn_unavailable_waiting`) |
| ESPN unreachable, past 02:30 CST | run (`time_fallback_espn_unavailable`) |
| Period never advanced, past 02:30 CST, nothing ran yet | run (`time_fallback_no_advance`) |
| `ESPN_GATE_MAX_ATTEMPTS` runs already started tonight | skip (`attempts_exhausted`) |

Four things that were wrong here before the 2026 hardening, kept as a record because each one is a class of mistake:

- The 02:30 fallback was `hour > 2`, **true from 21:00**. Since the post-game window opens around 20:00 CST, the fallback was in force for most of every night and `latestScoringPeriod` was only ever consulted between 00:00 and 02:29 CST. The fallback is now a datetime anchored to the morning after the NBA date.
- The fallback returned before the "have we already stored this period" comparison, so from 02:30 the pipeline **re-ran on every poll** until the window closed — despite a comment claiming the comparison prevented exactly that.
- Baselines came from **one team's newest row, used as an oracle for everyone**, unscoped by matchup period. A team a partial run missed could never be retried, and a new matchup period inherited the old one's watermark instead of reading as unseeded (which is how 13 of 66 periods lost their day-0 snapshot — `docs/PENDING_PROD_CHECKS.md` #3).
- Every ESPN error returned "run", so an outage produced a failing run every 15 minutes all night. Runs are now budgeted per night, and a gate that cannot reach ESPN does not assume the pipeline can.

### PipelineContext

`PipelineContext` is passed to `execute()` and provides:

- `ctx.log` — bound structlog logger with `pipeline`, `run_id` and the triggering request's `correlation_id`
- `ctx.increment_records(n)` — counter for records upserted
- `ctx.increment_failed(n, reason)` — items the pipeline gave up on but kept running past; makes the run `partial` (see [Partial success](#partial-success))
- `ctx.increment_skipped(n, reason)` — items intentionally not processed (not started, filtered out); informational
- `ctx.game_date()` — the NBA game date this run is for: `date_override`, else the batch's `nba_date`, else the 6 AM **Eastern** rule. Every pipeline goes through it
- `ctx.date_override` — backfill date (None = not a backfill). Pipelines key data-readiness checks off this, so it must not be set for ordinary runs
- `ctx.nba_date` — the triggering batch's game date, computed once and shared by every pipeline in the batch
- `ctx.options` — free-form per-run options from the trigger (e.g. `{"source": "cdn"}`)
- Auto-creates a `pipeline_run` audit record on start; marks success/failure on completion; a failure is reported to Sentry and posts a `pipeline_failed` alert. A readiness check that finds the upstream data not there yet raises `DataNotReady` (`pipelines/base.py`): still a `failed` run, so the next poll retries it, but it posts `pipeline_waiting` instead and is not sent to Sentry

### Audit Trail

Every pipeline execution writes a record to `nba.pipeline_runs` with:
- Pipeline name, run ID (UUID), status (`running` / `success` / `failed`)
- Start time, end time, duration, records processed
- Error message + traceback on failure

Stale `running` records (from crashed processes) are reset to `failed` on startup.

Every batch **decision** writes a record to `nba.pipeline_batches` — which pipelines the trigger chose to run, which it skipped and why (the reason slugs from `pipelines/gates.py`), and how each turned out once the background job finished. `pipeline_runs` records the runs that happened; this records the ones that didn't, which is the half that was missing when `daily_matchup_scores` went five days without running and the evidence had to be reconstructed from the shape of the data it failed to write (`docs/PENDING_PROD_CHECKS.md` #3).

Rows are written when a **post-game** batch reaches its per-pipeline decisions, and once per night when its window closes. Pre-game records only its dispatches, and has no completeness sweep: its window has no upper bound (so there is no "the night is over" moment), and a missed pre-game run costs a notification rather than data that cannot be recomputed. Polls that stop at an earlier gate ("no games", "before the window") are not recorded — `nba.cron_job_runs` already holds one row per trigger attempt with the response body. Every write is best-effort: an unwritable audit table degrades to no record, never to a skipped pipeline.

### Resilience

- **Retries**: `@with_retry(max_attempts=3)` decorator using tenacity with exponential backoff on `RetryableError` subclasses (`RateLimitError`, `NetworkError`, `ServerError`)
- **Circuit breakers**: `nba_api_circuit` and `espn_api_circuit` open after 5 consecutive failures, recover after 60s
- **stats.nba.com 5xx / empty bodies**: `utils/patches.py` re-asks a stats.nba.com request up to 4 times (1 s, 2 s, 4 s apart, and within 20 s in all — a re-ask's timeout is what is left of that) when the answer is a 5xx, empty, or not JSON, then raises `ServerError` / `NetworkError` with the status code so `@with_retry` retries the call. The re-asks sit below `nba_api_circuit`: the circuit counts a call that stayed bad after them, not each flaky response. Each re-ask logs a `stats_reask` warning, so a night of flaky answers that all came good is still visible. 4xx is not retried; cdn.nba.com (live) responses are left alone
- **cdn.nba.com with no answer**: the live scoreboard and box score requests get 4 s to connect and 3 s more to be answered, and one that gets no answer (a timeout, a failed connection or proxy tunnel, a broken HTTP/2 stream) is asked once more on a new connection, with what is left of the caller's timeout (30 s). The proxy's entry nodes go silent now and then: a kept tunnel through one used to hold its request for the whole 30 s and fail the run, and a new connection waited 15 s on a silent first address before trying the next. Each second ask logs a `cdn_reask` warning with what the first one cost. An answer of any status is never asked again
- **HTTP client**: `ResilientHTTPClient` combines retry + circuit breaker with classified error types

### Extractors

Extractors in `pipelines/extractors/` wrap external data sources:

- `NBAApiExtractor` — wraps `nba_api` endpoints (PlayerGameLogs, BoxScoreAdvanced, LeagueLeaders, live BoxScore)
- `ESPNExtractor` — ESPN Fantasy API (ownership percentages, matchup scores, roster data)
- `YahooExtractor` — Yahoo Fantasy API

### Background Jobs (`/all` endpoint)

The `/v1/internal/pipelines/all` endpoint returns immediately with a `job_id`. Pipelines run in the background sequentially. Use `GET /v1/internal/pipelines/jobs/{job_id}` to poll status. The in-memory `JobManager` keeps the last 100 jobs; jobs are lost on restart.

## Alerting

`services/alert_service.py` sends ops alerts to the app's owners and/or one Discord (or Slack) incoming webhook. Both are set on production only; with neither (local, tests, staging) every event is a logged no-op.

- **The owners** (`OPS_ALERT_USER_IDS`, usr.users ids, comma-separated) hear through the app's own sender (cv_core.notifications, the same Resend email and web push the user alerts use). A **critical** alert and its **recovered** note push to every device the owner turned push on for, and email when no device takes it (none enrolled, every push refused, the devices couldn't be read, or no `VAPID_PRIVATE_KEY`); a **warning** emails, and so does a **notice**, which tells of something the app did by itself and asks for nothing. An email counts as delivered only with `RESEND_API_KEY` set (without it the sender only logs it). A push's tag is `ops:<key>`, so the recovered note replaces the alert on the phone, and a tap opens the app. The owner's own alert channel picks don't apply: ops alerts aren't one of the kinds in the Notifications table.
- **The webhook** (`ALERT_WEBHOOK_URL`) gets every alert, as before. The GitHub Actions failure steps post there too, when their `ALERT_WEBHOOK_URL` secret is set.
- One destination failing never stops the other; `notify` answers True when at least one took it.
- **Railway's project webhook** posts deploys that failed, crashed or ran out of memory to `POST /v1/webhooks/railway` on the public port, with `Authorization: Bearer <RAILWAY_WEBHOOK_TOKEN>` as a custom header (its own secret, so Railway never holds the token that starts pipelines, and it can be changed alone): each is a critical `railway:<event>:<environment>:<service>` alert (30 min dedupe, so a crash loop is one alert). Anything else Railway sends, and preview environments, are answered 200 and dropped. Set up in Railway: project Settings, Webhooks: URL `https://data.courtvision.dev/v1/webhooks/railway`, events Deployment failed, crashed and OOM killed, and the header. The route needs no database connection, so with Postgres down the alert still reaches `ALERT_WEBHOOK_URL` (owners need the database for their devices and address). The data platform's own outage is the outside uptime check's to report: a service that is down can't take its own crash event.
- **The morning check** is gofer's `data-quality` job (7:00 AM ET), `POST /v1/internal/quality/run?triggered_by=gofer`: critical checks alert one by one (`quality_critical`), and the warning checks that failed go in one `quality_warnings` email. Runs started by hand, from the dashboard or from the `quality-check` workflow (now manual only) send no list.

- **Dedupe is in memory, per `key`, per process.** An event whose key was sent less than its window ago is dropped (`alert_deduped` log line). The private and public uvicorn processes keep separate maps and a restart clears them, so a crash-looping service can re-send once per restart — Railway's "crashed" webhook is the primary signal there. The stamp is recorded before the POST, so a dead webhook cannot turn every event into a 5 s stall.
- **Never raises.** A failed POST is one `alert_send_failed` warning; pipeline threads, request handlers and `/health` are never affected. The call is synchronous (`httpx.Client`, 5 s timeout); async callers use `notify_async`.
- Discord embeds carry the title (prefixed `[CRITICAL]`, `[WARNING]`, `[NEWS]` or `[RECOVERED]`), description, colour by severity, fields, timestamp and a footer `<environment> · <version>`; Slack gets the same as `{"text": ...}`. Bodies are scrubbed for `token=`/`espn_s2=`-style secrets.
- `recovered(key, ...)` posts a green note and clears `key`'s dedupe stamp so the next occurrence alerts again.

### Little checks in the code

A check beside the code it is about goes to our own metrics proxy ([moxie](https://github.com/court-vision/moxie)), which keeps it, shows it on the dashboard's Metrics page and alerts by the rule declared with it: `services/price_checks.py` has `board.prices` (a board stored in the morning has enough players) and `night.prices` (every team still to play tonight has at least 10 players with a price, and at most 10 of those asked about have none). Recording one returns at once and never raises, and no code may read one back to decide anything. Declare a new one in a module that both processes import (`main.py` and `main_public.py`): each says what it measures when it starts, and the proxy goes by the last list; `tests/unit/test_price_checks.py` holds the two to the same.

### Event catalogue

| `key` | Severity | Fires when | Dedupe | Hook |
|---|---|---|---|---|
| `pipeline_failed:<pipeline>` | critical | `execute()` raised (anything but `DataNotReady`, next row); the run is recorded as `failed` and the exception is captured by Sentry. Live-stats failing all night is one message | 6 h | `pipelines/base.py` `_run_sync` |
| `pipeline_waiting:<pipeline>` | warning | `execute()` raised `DataNotReady`: a readiness check found the NBA API without the night's games yet (`player_game_stats`, `player_season_stats`, `team_stats`), or with a game it has not finished with (`game_schedule`: still in play in the league game log, behind its final box score, or on a poll that could not read the box scores). The run is recorded as `failed` so the next poll of the night's window retries it; nothing goes to Sentry. Its own key, so a night of waiting does not use up `pipeline_failed`'s window. A night that never completes still ends in `post_game_incomplete` | 6 h | `pipelines/base.py` `_run_sync` |
| `pipeline_partial:<pipeline>` | warning | A *successful* run with `records_failed > 0` where nothing succeeded (`records_processed == 0`) or more than 20 % of attempted records (processed + failed) failed | 24 h | `PipelineContext.mark_success` |
| `cron_failure_streak:<job>` | critical | A gofer failure report brings the job's consecutive failures (counted over its last 10 rows) to **exactly** its threshold: in `ALERT_CRON_STREAK_THRESHOLDS`, unknown jobs 2 (a failed look of a durable flow counts, and is tried again after 30 s, then a minute, and so on) | 6 h | `POST /v1/internal/cron/job-runs` |
| `cron_failure_streak:<job>:recovered` | info | A success report follows a streak ≥ threshold; also clears the streak key's dedupe | — | same |
| `post_game_incomplete:<nba_date>` | critical | The post-game window closed with one or more pipelines having no successful run for that NBA date. Fires once per night — latched on a `window_closed` row in `nba.pipeline_batches`, so it survives the 03:00 CST deploy landing mid-window | 12 h | `services/post_game.py` `incomplete_alert` |
| `deploy_dispatch_failed` | critical | Any GitHub `repository_dispatch` in `POST /v1/internal/pipelines/deploy` raised or answered non-2xx; the endpoint answers 502 so gofer records a failure (which in turn feeds the `deploy` streak, threshold 1) | 12 h | `api/v1/pipelines.py` |
| `quality_critical:<check>` | critical | A `critical`-severity data-quality check failed or errored in a run | 24 h | `DataQualityService.run_checks` |
| `quality_warnings` | warning | The morning run (gofer's `data-quality` job) had warning checks fail: one alert listing each with its message | 20 h | `DataQualityService.run_checks` |
| `model_finding:<finding>` | warning | The newest night's score leaves the pricing model wrong in a way that has lasted: over four weeks (ten nights or more), lines or minutes that run at least half a point or half a minute high or low (`points_high`, `points_low`, `minutes_high`, `minutes_low`), chances to play at least 4 points off (`chance`), both three times past what luck does, or lines no closer than a plain season average (`average`). Sent once: not when any night of the two weeks before had it, nor when an old night is scored again | 20 h | `ModelScorePipeline._tell` |
| `model_live:<version>` | notice | A refit of the pricing model held on a week of new games and the engine prices from it now | 24 h | `pipelines/model_trial.py` |
| `railway:<event>:<environment>:<service>` | critical | Railway's project webhook reports a deploy that failed, a crash or an out-of-memory kill (not preview environments) | 30 min | `POST /v1/webhooks/railway` |
| `espn_id_taken:<espn_id>` | warning | `player_game_stats` matched a box-score player to an ESPN id by name, but another `nba.players` row already holds it (`espn_id` is unique). His line is stored without the id and the holder keeps it; the fields name both rows. Clear the wrong row's `espn_id` and the next run gives it to him | 24 h | `pipelines/player_game_stats.py` `claim_espn_id` |
| `lineup_alerts_backend_unavailable` | warning | Three or more team evaluations in one `lineup_alerts` run got no usable answer from the backend (`services/backend_client.py`: connection error, timeout, non-200, malformed body). Those teams are logged `failed` and retried next poll | 6 h | `LineupAlertsPipeline.execute` |
| `health_degraded` | critical | `GET /health` answered 503 — per process, so a database outage can produce one embed from the private process and one from the public one | 30 min | `core/health.py` |

### Partial success

`PipelineResult` carries `records_processed`, `records_failed`, `records_skipped` and `partial` (a success with failures); the run's message names the failure reasons (`… — 2 of 10 records failed (KeyError=2)`) and `pipeline_partial` is logged at warning. `nba.pipeline_runs` is unchanged — its schema belongs to `backend/migrations`, so the counters live only in the result, the message and the logs. Wired in:

| Pipeline | `increment_failed` | `increment_skipped` |
|---|---|---|
| `daily_matchup_scores` | a team's ESPN/Yahoo fetch or upsert raised | team returned no matchup data |
| `lineup_alerts` | a team's alert processing raised; the backend evaluate call was `unavailable`; an alert email bounced | the backend answered `noop` (nothing actionable) or `skipped` (e.g. `can_write:no_credentials`, `date_mismatch`) |
| `playoff_bracket` | a series upsert raised | — |
| `game_start_times` | a game with an unparseable `gameDateTimeEst`; the CDN → static-file fallback counts as one failed fetch | preseason / placeholder / non-NBA games |
| `live_game_stats` | a tipped-off game with no live box score | games not started yet |

### Production drills

The cron router is mounted on the private process only, so the streak drill runs from inside the container (`railway ssh --service data-platform --environment production`, then `python3` — the image has no `curl`). `alert-test` is an unknown job, so its threshold is 2:

```bash
railway ssh --service data-platform --environment production
python3 - <<'PY'
import json, os, urllib.request
BASE = "http://[::1]:8001/v1/internal/cron/job-runs"
def report(result, minute):
    body = {"job_name": "alert-test", "triggered_at": f"2026-08-26T01:{minute:02d}:00Z",
            "completed_at": f"2026-08-26T01:{minute:02d}:02Z", "duration_ms": 2000, "result": result,
            "http_status": 200 if result == "success" else 502, "attempts": 1,
            "error_message": None if result == "success" else "alert drill"}
    req = urllib.request.Request(BASE, data=json.dumps(body).encode(), method="POST",
        headers={"Authorization": f"Bearer {os.environ['PIPELINE_API_TOKEN']}", "Content-Type": "application/json"})
    print(result, minute, urllib.request.urlopen(req).status)
report("failure", 1); report("failure", 2)  # -> one "[CRITICAL] Cron job failing: alert-test (2 in a row)" embed
report("failure", 3)                        # -> nothing (streak 3 != threshold 2)
report("success", 4)                        # -> "[RECOVERED] Cron job recovered: alert-test"
PY
```

The four `alert-test` rows show up in the dashboard timeline; remove them with `DELETE FROM nba.cron_job_runs WHERE job_name = 'alert-test'` when done. Other drills: point `DATA_PLATFORM_GITHUB_REPO` on staging at a bogus repo and `POST /v1/internal/pipelines/deploy?source=manual&service=data_platform` → 502 + a `deploy_dispatch_failed` embed (staging has no webhook, so watch the `alert_skipped` / `github_dispatch_failed` log lines there); trigger a pipeline against a broken upstream → one `pipeline_failed` embed however many times it is retried within 6 h.

## Database Schema Overview

All models use Peewee ORM. The schema itself belongs to `backend/migrations` — the backend applies the chain at startup and this service never creates or alters a table; `init_db()` refuses to start against a database with no migration state. A new table therefore ships in two steps: the backend's migration first, then the code here that writes it.

Key tables written by this service:

| Table | Pipeline |
|---|---|
| `nba.player_game_stats` | PlayerGameStatsPipeline |
| `nba.player_season_stats` | PlayerSeasonStatsPipeline |
| `nba.player_advanced_stats` | PlayerAdvancedStatsPipeline |
| `nba.player_ownership` | PlayerOwnershipPipeline |
| `nba.player_rolling_stats` | PlayerRollingStatsPipeline |
| `nba.player_profiles` | PlayerProfilesPipeline |
| `nba.draft_market`, `nba.player_projections` (`source='espn'`) | PreseasonMarketPipeline |
| `nba.player_projections` (`source='cv'`) | CVProjectionPipeline |
| `nba.player_projections` (`source='cv_live'`), `nba.morning_inputs` | LiveProjectionPipeline, and AnalystPipeline when it stores them again |
| `nba.player_projections` (`source='cv_live_shadow'`; live, also `source='cv_live'` again after its reads), `nba.daily_rankings` (`source='cv_plain'` and `source='cv'` again when live, `source='cv_shadow'` in shadow), `nba.analyst_reads` | AnalystPipeline |
| `nba.model_scores` | ModelScorePipeline |
| `nba.night_lines` | ModelScorePipeline |
| `nba.model_versions` | ModelRefitPipeline, ModelTrialPipeline (the trial); `services/model_versions.py` writes when one was adopted and dropped |
| `nba.night_prices` | No pipeline: `POST /v1/internal/night-prices` (`services/night_prices.py`), which gofer calls after the pricing engine has priced again |
| `nba.player_history` | SeasonHistoryPipeline |
| `nba.injury_reports`, `nba.injury_report_lines` | InjuryReportHistoryPipeline |
| `nba.projection_adjustments` | The projections editor (`api/v1/projections.py`) and `scripts/seed_projection_adjustments.py`; append-only. Two scopes: `preseason` adjustments, read by `cv-projection`, and `season` notes, read by `live-projection` (`services/live_notes.py` says when one is still in force). A third scope, `analyst`, is the analyst pipeline's own notes: live, `live-projection` reads them under the `season` notes; in shadow they are read only by its second projection |
| `nba.team_stats` | TeamStatsPipeline |
| `nba.games` | GameSchedulePipeline, GameStartTimesPipeline |
| `nba.live_player_stats` | LiveGameStatsPipeline |
| `nba.game_plays`, `nba.game_play_feeds` | `POST /v1/internal/live-plays` while a game is on (`services/game_plays.py`), then GamePlaysPipeline once the night is over |
| `nba.player_injuries` | AvailabilityPipeline, as a copy of each date's verdicts for the table's readers (`write_injuries_compat`). ESPNInjuryStatusPipeline, which wrote it once a game day, was retired 2026-12 |
| `nba.breakout_candidates` | Nothing since 2026-12 (BreakoutDetectionPipeline retired; the stored picks are kept) |
| `nba.pipeline_runs` | All pipelines (audit) |
| `nba.pipeline_batches` | Pre-game / post-game trigger endpoints (batch decisions) |
| `stats_s2.daily_matchup_scores` | DailyMatchupScoresPipeline |

## Adding a New Pipeline

1. Create `pipelines/my_pipeline.py` extending `BasePipeline` with a `config` class attribute
2. Implement `execute(self, ctx: PipelineContext) -> None`
3. Register it in `pipelines/__init__.py` — add an import and an entry in `PIPELINE_REGISTRY`
4. Add a trigger endpoint in `api/v1/pipelines.py` and name its last path segment in the config as `trigger_slug` — the dashboard's Run button posts there. A `SCHEDULED` pipeline with its own gofer job names it as `cron_job`; the other categories inherit their batch job (`CATEGORY_CRON_JOBS`). `tests/api/test_pipeline_registry_metadata.py` fails a registered pipeline that skips this
5. Add the table: a migration in the backend, and its model in `db/models/nba/`, or in cv-core when the
   backend reads the table too (the cv-core README has the steps)

## Production Deployment

Deployed on Railway. The container runs `entrypoint.sh`, which starts:

- **Private server** (`::8001`, IPv6) — reachable only on Railway's internal network by gofer and backend
- **Public server** (`0.0.0.0:$PORT`) — routed from `data.courtvision.dev`; serves the dashboard UI only

Environment variables are set as Railway service variables. `DATABASE_URL` uses Railway's private PostgreSQL URL.

Deploys go through `railway up` (a tarball upload), which does **not** set `RAILWAY_GIT_COMMIT_SHA` in the container. Both deploy jobs in `.github/workflows/deploy.yml` therefore run `railway variable set "APP_VERSION=${GITHUB_SHA::7}" --service <service> --skip-deploys` right before `railway up` (warn-only, so a CLI hiccup never blocks a deploy); `APP_VERSION` is what `/health`, the logs, alert footers and Sentry's `release` report. Without it the version reads `dev`.
