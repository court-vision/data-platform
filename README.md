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

- **gofer** (Go) decides when the pipelines run: its clocks and its durable flows call this service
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
| Emails and pushes | gofer's `notifier` |
| Auth | Between services a bearer token (`PIPELINE_API_TOKEN`); the dashboard's page has a key of its own (`DASHBOARD_KEY`) |
| Container | Docker (python:3.12-slim-bookworm) |

## Directory Structure

```
data-platform/
├── main.py                  # Private app (port 8001) — what our services ask of this one
├── main_public.py           # Public app (port 8080) — the dashboard, its routes, and Railway's webhook
├── entrypoint.sh            # Starts both servers in the same container
├── Dockerfile
├── pyproject.toml
├── requirements.txt
├── requirements-dev.txt
│
├── api/v1/
│   ├── pipelines.py         # Pipeline trigger endpoints (/v1/internal/pipelines/*)
│   ├── live_plays.py        # Reads the plays of the games in play, answers what changed (/v1/internal/live-plays)
│   ├── dashboard.py         # Pipeline monitoring dashboard (/v1/dashboard/*)
│   ├── sign_in.py           # Signing in to it (core/dashboard_auth.py says how that works)
│   ├── by_hand.py           # What its buttons set off, handed on to the private app
│   ├── projections.py       # Projections editor (/v1/dashboard/projections/*)
│   ├── measured.py          # What our services measure, asked of moxie for the page (/v1/dashboard/read/*)
│   ├── model_scores.py      # How the pricing model did, its chances by injury status, its ideas and its refits (/v1/dashboard/model*)
│   ├── night_prices.py      # Keeps tonight's prices when the engine has priced again (/v1/internal/night-prices)
│   └── quality.py           # Data quality check endpoints (/v1/internal/quality/*)
│
├── pipelines/
│   ├── __init__.py          # PIPELINE_REGISTRY + run_pipeline / run_all helpers
│   ├── base.py              # BasePipeline — template method, async execution, execution lock
│   ├── config.py            # PipelineConfig dataclass, PipelineCategory enum
│   ├── context.py           # PipelineContext — run tracking, logging, timing, game date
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
│   ├── nfl_week.py          # Football: ESPN's players, schedule and projections
│   ├── nfl_stats.py         # Football: what happened, from nflverse
│   └── mlb_facts.py         # Baseball: all of it, from ESPN
│
├── sources/                 # Reading the outside: one module for each source
│   ├── base.py             # BaseExtractor
│   ├── nba_api.py          # NBAApiExtractor (PlayerGameLogs, BoxScore, etc.)
│   ├── espn.py             # ESPNExtractor (ownership, matchup scores)
│   ├── espn_fantasy.py     # EspnFantasyExtractor (ESPN's fantasy API without a sign-in, whatever the sport)
│   ├── espn_nfl.py         # EspnNflExtractor (the same, what is asked of football)
│   ├── espn_mlb.py         # EspnMlbExtractor (the same, what is asked of baseball)
│   ├── nflverse.py         # NflverseExtractor (nflverse's nightly CSV files)
│   ├── yahoo.py            # YahooExtractor
│   ├── nba_cdn.py           # The NBA's public files: the schedule, the scoreboard
│   └── patches.py           # Monkey-patches nba_api (applied before any imports)
│
├── core/
│   ├── settings.py          # Pydantic Settings — all env vars with defaults
│   ├── locks.py             # Advisory-lock execution locks (one run per pipeline)
│   ├── middleware.py        # CORS, request logging
│   └── db_middleware.py     # Per-request DB connection management
│
├── db/
│   ├── base.py              # The connection pool, plugged into cv-core's tables; init_db(), close_db()
│   └── models/              # Only the tables the backend never touches; the rest are cv_core.db.models
│       └── nba/             # PipelineBatch (every batch *decision*), PlayoffSeries,
│                            # ModelScore, NightLine, NightPrice, MorningInputs, InjuryReport
│
├── schemas/                 # Pydantic response models (pipeline, dashboard, quality)
├── services/                # In folders with an order: each imports only from those below it (.importlinter)
│   ├── pages/               # What a page of the ops dashboard, or the website's desk for us, asks for
│   │   └── model_lines.py             # Projected against actual: a season's nights, a night's players, a player's nights
│   ├── steps/               # What gofer's clock and the flows on Restate call, a step at a time
│   │   └── plans.py                   # What a night and a morning have to run, and one run of a pipeline out of one
│   ├── checks/              # Whether what we stored is right and the database is well, and who hears of it
│   │   ├── data_quality_service.py    # Runs the checks, keeps a failed check's offending rows
│   │   ├── consistency_checks.py      # Cross-table checks: one table held against another
│   │   ├── quality_check.py           # The shape of one check
│   │   ├── ops_checks.py              # What we measure of our own jobs, pipelines and nights, and when it alerts
│   │   ├── price_checks.py            # The same, of the boards and tonight's prices
│   │   └── database_hardware.py       # How much memory and processor Postgres takes, which it can't say itself
│   ├── facts/               # What the pipelines and the pages both read and work out from the tables
│   │   ├── model_scores.py            # The pricing model's scored nights, read: misses, leans, findings
│   │   ├── model_versions.py          # The model's refits, and which one the engine prices from
│   │   ├── model_tuning.py            # When a refit is made and tried, without anyone pressing a button
│   │   ├── model_ideas.py             # What has been tried on the pricing model, as the engine tells it
│   │   ├── night_prices.py            # Tonight's prices, kept as the engine changes them
│   │   ├── nfl_facts.py               # A football season put together from its sources, for the tables and for the model's files
│   │   ├── nfl_store.py               # The same into schema `nfl`: which source has the say on what
│   │   ├── mlb_store.py               # Baseball's facts into schema `mlb`
│   │   ├── upserts.py                 # Rows of facts into their table, where one that says nothing new is left alone
│   │   ├── gates.py                   # Pure batch-gate decisions (windows, ESPN batch gate)
│   │   └── transformers/              # A source's rows in our words (plays, news, minutes, category scores)
│   └── clients/             # The way out: one module for each service that we call
│       ├── notifier.py                # The notification service's client: a user's alert, sent the way they picked
│       └── owners.py                  # Telling the owners something at once, through the same service
├── static/                  # NBA schedule JSON files, the preseason projection's coefficients
├── dashboard/               # React dashboard (bun + Vite) — see "Dashboard (React app)"
├── tests/
└── scripts/                 # Utility scripts (OpenAPI and contract exports, the replay's copy of
                             # the tables, a seeded database for the engine's Postgres tests)
```

### Where a module goes

A folder imports only from those below it: `api`, then `pages`, `steps`, `pipelines`, `checks`, `facts`, `sources`, `clients`, `db`
and `core`. Each folder's `__init__.py` says what belongs in it, a test refuses a module that sits beside the folders, and
`lint-imports` holds the order in CI. What went against it on the day of the move is listed in `.importlinter`: that list only gets
shorter, since an import that is gone has to leave it too.

### No model runs here

Every projection Court Vision stores or shows is worked out by the pricing engine in the features
service (Rust): the live projection each morning, the analyst's pair and its reading of the season,
a note tried in the editor, which notes still hold, the chance behind an injury status, the preseason
projection. Its numbers are fitted there too. The engine reads the season it prices off the database by
itself, and this platform reads none of it a second time: `services/facts/` holds what the preseason question
carries with it (`projection_inputs.py`, `projection_shapes.py`), and the live-projection pipeline asks
the tables only what it waits on, whether last night's box scores are in.

One fitted file is still kept here, `static/cv_projection_coefficients.json`, because the question for the
preseason projection carries its coefficients with it. It is fitted again once a year, by the engine:
`replay preseason`, in features' README.

The tests of this service ask a stand-in that answers for the engine from the same tables with plain
figures (`tests/engine_standin.py`). A rule of the model is tested in features, never here.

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

Every question this service asks another goes through `services/clients/service_client.py`, with a `Route` from
[typestry](https://github.com/court-vision/typestry): the types there are generated from the answering
service's own code, so nothing here describes a message by hand. Each service has a door on top of it:

- features (`typestry.features`): `services/clients/features_client.py`, which `engine_client.py`,
  `valuation_client.py` and `ledger_rebuild.py` ask through
- the backend (`typestry.backend_jobs`): `services/clients/backend_door.py`, which `backend_client.py` (a team's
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

# Install the local package (db/, sources/, core/ as importable packages)
pip install -e .

# Install dev/test dependencies
pip install -r requirements-dev.txt
```

## Environment Variables

Copy `secrets.env` to `.env` (or export directly). All settings are in `core/settings.py`.

| Variable | Required | Default | Description |
|---|---|---|---|
| `DATABASE_URL` | Yes | — | PostgreSQL connection URL (e.g. `postgresql://user:pass@host/db`) |
| `PIPELINE_API_TOKEN` | Yes | — | Bearer token required by all `/v1/internal/*` endpoints. Our services share it, and no browser gets it |
| `DASHBOARD_KEY` | On the public server | — | What the dashboard is signed in to with, and the only thing that takes it: at least 32 characters (`openssl rand -hex 32`). A sign-in lasts 90 days in that browser; a new key ends them all. Unset → nobody can sign in, and the page says so |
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
| `BACKEND_INTERNAL_URL` | No | — | Backend base URL for the lineup-alerts pipeline's `POST /v1/internal/jobs/lineup/evaluate` and the analyst's reads (`POST /v1/internal/jobs/analyst/read`) (both authenticated with `PIPELINE_API_TOKEN`). Unset → the pipeline logs `backend_not_configured` and evaluates nothing. Must be `http://*.railway.internal` on Railway: prod `http://backend.railway.internal:8080` (the Railway service is named `api`; its private domain is `backend`), staging `http://api-staging.railway.internal:8080` |
| `FEATURES_SERVER_ENDPOINT` | No | — | The features service, the only one that values the morning's standard boards (`POST /v1/boards/daily`, on the facts `services/facts/board_facts.py` reads), the projections editor's ranks (`POST /v1/boards/standard`) and the move ledger's moves (`POST /v1/ledger/score`). Its pricing engine also builds each morning's live projection and the analyst's pair (`POST /v1/morning`), prices a note tried in the projections editor (`POST /v1/morning/try`) and works out the preseason projection from the inputs this platform sends it (`POST /v1/preseason`: the `cv-projection` pipeline, the projections editor's lines and its preview of an adjustment), all through `services/clients/engine_client.py`. When it can't answer, the boards, ledger, live projection, analyst and cv-projection runs fail and the next one asks again; the editor's page and its previews answer 503 (with the engine up and only the valuation away, the page shows its lines without ranks). Must be `http://*.railway.internal` on Railway: prod `http://features.railway.internal:8080` (a reference to the api's) |
| `FEATURES_TOKEN` | No | — | The token the features service checks (`Authorization: Bearer`), the one the backend and gofer send it (a reference to the api's). Unset → no boards, no ranks and no ledger (those runs fail) |
| `RESTATE_INGRESS_URL` | No | — | Restate's ingress, where a change made by hand (a pipeline's own route, the dashboard's Reprice now) tells the durable flows to have the engine price again, and where a past night is started again (`services/clients/flows_client.py`). Unset → nothing is told, and Reprice now and a night's backfill answer 503. Must be `http://*.railway.internal` on Railway: prod `http://restate.railway.internal:8080` |
| `METRICS_URL` | No | — | Where the metrics proxy ([moxie](https://github.com/court-vision/moxie)) is, for what this service measures about itself (`services/checks/ops_checks.py`, and how long each request took), and for the dashboard, whose Overview, Latency and Website pages read from it (`api/v1/measured.py`). Unset, or without its token → nothing is kept or sent, and those pages say so. On Railway a reference to moxie's private address |
| `METRICS_TOKEN` | No | — | The token the metrics proxy takes (a reference to moxie's) |
| `ANALYST_MAX_READS` | No | `20` | The most players the analyst reads in a run (the `analyst` pipeline, once a morning), the strongest reasons first; the rest wait for the next run. Only players the points board ranks in its top 200, or who already carry a note of the analyst's, are screened at all. The model, the prompt and the month's budget for reads are the backend's (`ANALYST_*` there) |
| `ANALYST_LIVE` | No | `true` | Whether the analyst's notes reach the projection and boards everybody sees (the Live rankings plan, step 5). `false` puts it back in shadow from the next run: its notes then move only a second projection and second boards, and the morning's projection is built without them |
| `BACKEND_TIMEOUT_SECONDS` | No | `45` | Read timeout per evaluate call (connect timeout is fixed at 5 s; no retry) |
| `OPS_ALERT_USER_IDS` | No | — | usr.users ids (comma-separated) of the app's owners, for what `services/clients/owners.py` tells them. Set on **production only**. See [Alerting](#alerting) |
| `NOTIFIER_URL`, `NOTIFIER_TOKEN` | No | — | The notification service (gofer's `notifier`), over private networking on Railway, and the token it takes. It sends the users' alerts (`services/clients/notifier.py`) and what the owners are told. Without them nothing is sent. See [Alerting](#alerting) |
| `RAILWAY_WEBHOOK_TOKEN` | No | — | Bearer token Railway's project webhook sends to `POST /v1/webhooks/railway`, and the only token that route takes (never the pipeline token). Unset → the route answers 503. Set on **production only**. See [Alerting](#alerting) |
| `SENTRY_DSN` | No | — | Sentry DSN; unset → the SDK is not initialised |
| `SENTRY_ENVIRONMENT` | No | Railway environment name, else `development` | Sentry environment tag |
| `APP_VERSION` | No | — | Build identifier reported by `/health`, logs and Sentry's release. The deploy workflow sets it (`railway variable set APP_VERSION=<sha7>`) before `railway up`; falls back to `RAILWAY_GIT_COMMIT_SHA[:7]`, then `dev` |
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
- **Private** (`::8001`) — what our services ask, `/v1/internal/*`, with the shared token
- **Public** (`0.0.0.0:8080`) — the dashboard with its own routes, `/v1/dashboard/*`, behind the page's sign-in, and Railway's webhook. No `/v1/internal/*`, no API docs and no `/openapi.json`. Its schema comes from `python scripts/export_openapi.py` (offline, no database), which is what the dashboard's types are generated from

### Dashboard (React app)

`dashboard/` is a Vite + React + TypeScript app styled with the frontend's own theme. It has no server of its own: `bun run build` writes static files to `dashboard/dist`, the Docker image builds them in a `bun` stage, and the public app serves them from `/`. Python stays the only thing that reads the database. Without a build, nothing is mounted and `/` answers with JSON, so the Python tests never need bun.

```bash
# terminal 1 — the API the app calls (8080 is the features service locally)
DASHBOARD_KEY=$(openssl rand -hex 32 | tee /dev/stderr) uvicorn main_public:app --port 8002    # prints the key to sign in with

# terminal 2 — Vite on :5173, proxying /v1 to :8002, so one origin and no CORS
cd dashboard && bun install
bun run dev

# terminal 3 — only for the buttons that run something: the private app, where the public one looks for it
uvicorn main:app --host ::1 --port 8001
```

With `VITE_DEV_SIGNED_IN=1` the page starts past its sign-in (dev only), for a browser test that makes up the answers.

| Command (in `dashboard/`) | What it does |
|---|---|
| `bun run build` | `tsc`, `vite build`, then `scripts/check-build.ts`, which fails the build when a desk theme listed in `themes.ts` has no token block in the CSS or the desk fonts are undefined (either paints the page wrong, with no error) |
| `bun run test` | Unit tests for the pure logic (`src/lib`) and the pages, rendered to markup with no DOM. `bunfig.toml` preloads `src/test-setup.ts`, which turns each CSS module into a map from every class to its own name, so a test reads `class="row"` |
| `bun run take-look` | Downloads the frontend's look (see Look below). `dev`, `build`, `typecheck` and `test` do it first, so it is seldom run by hand |
| `bun run generate:api` | Writes `src/types/generated/api.ts` from the public app in this checkout, with [typestry](https://github.com/court-vision/typestry)'s generator |

**After changing a response model the dashboard reads**, run `bun run generate:api` in the same commit — CI's `dashboard` job runs it too and fails on a difference. No copy of the API itself is kept: the types are the only generated file.

Response models the dashboard consumes extend `schemas.common.ApiModel`, so fields with defaults are `required` in the schema and come out as `field: T | null` rather than `field?: T | null`.

**Pages.** Each page is a client-side route in `src/App.tsx`, a line in `src/components/shell/nav.ts`, and its own `/v1/dashboard/*` endpoint (but Messages, which reads GitHub), so a slow query on one page never slows another's poll. The bar has three tabs, Overview, Latency and Data; the last tab opens a menu of the pages about one thing (`MORE` in `nav.ts`), and 1 to 9 open them all in order. A new page goes in the menu:

| Route | Endpoint | What it shows |
|---|---|---|
| `/` Overview | `/read/now`, `/read/points` (15 s), `/read/metrics`, `/read/totals` (60 s) | All of Court Vision as it is now, from what every service sends through [moxie](https://github.com/court-vision/moxie). A map of the services (`src/lib/services.ts` says where each stands and what each line is): whether it is up, its own figures over the last 24 hours and an hour a bar, and on the lines between them how much one asks another and how fast. A line moves while its metric had a point in the last two minutes. Under it, what all services take together: the memory and the processor added up over time (`?hardware=7d\|30d\|90d`, 24 hours without it), and who the sum is without. Then the alerts open now with what to do about each (above it while one is critical), those that closed in the window, and a row for each metric with how its points ended by day. Picking a service (`?service=`) shows how it is, its open alerts, its five slowest routes, its own metrics and, for the two that `/services` asks, the version it runs; `?window=7d\|90d` is in the URL (30 days without it). `/metrics` leads to the alerts. Whether a service is up is what `watcher` says of it (`service.up`); while the numbers can't be read, the page shows what each service's `/health` says (`/services`) |
| `/data` Data | `/status` (30 s), `/freshness` and `/quality` (60 s), and `/read/points`, `/read/totals` for the runs of the pipelines, of gofer's jobs and of the checks | The data from the outside in. The pipelines by category with a Run button, each with the tables it writes (`PipelineConfig.target_table`) and the date they run through: a category is one line until it is opened (`?open=`), and what failed or is behind shows either way. Nightly tables are judged against the schedule's game days (post-game tables through the last settled night, pre-game tables through the last day whose first tip-off has passed); live, scheduled and conditional writers are shown, not judged. The scheduler timeline looks back 6 h, 24 h, 3 d or 7 d (`?scheduler=24h\|3d\|7d`); runs that land in the same column are drawn as one mark in the worst colour among them, so a night of 5-second polls stays readable and a failure still shows; such a mark opens onto its newest run (duration, HTTP status, why it failed, the request id) and the runs in it that failed or were retried. What a mark opens onto is asked for when it is opened, and moxie does the counting (`src/lib/timeline.ts`). Then the checks on the data: what the latest run found, and a checks × runs matrix that tells a failure new tonight from one a week old; a check's name opens what it asserts, the table and pipelines it guards, and its SQL (`?runs=50\|100`). `/quality` leads to them |
| `/projections` Projections | `/projections` (on open, after a write, on Refresh) | Court Vision's projection: every player's published line with our rank beside ESPN's, in points or 9-cat. A row opens onto the four lines it is built from, the versions of its adjustment, and the editor. An edit must be previewed (the line and the rank move) before it can be saved; a save republishes. Format, filter, sort, search and the open player are in the URL. Its second view (`?view=analyst`, reading `/projections/analyst` on open and on Refresh) is the analyst's morning, in shadow: each read with why the screen picked the player, what it came to, the note it left with the items it rests on and what it says against a note written by hand; the player on the live projection beside the second one; the widest moves between the two points boards; the morning's cost and the month against its cap. `?day=` picks an older morning and `?reads=changed\|trouble` narrows the reads; a name opens the player's row on his season note |
| `/model` Model | `/model/lines` (30 min), `/model/lines/nights/{date}`, `/model/lines/players/{id}` | What the pricing model projected each morning against what happened that night, in one view: pick a stat, a night or a player and the rest follows, and the address keeps the pick. The season's chart (projected, actual, a flag where the model changed, how much closer than the usual lines alone it has been over four weeks), who made the night's miss, and why a line says what it says: the steps it was built in, each with the adopted ideas behind it. Above it, what has been wrong with the model for weeks |
| `/model/chance` | `/model?days=&ahead=` (30 min), `/model/nights/{date}` | The chance to play, against how often those players played, and the tables: misses and leans by stat and by group, on lines told the same morning, a week or four weeks ahead, and one night's players with each price they had |
| `/model/ideas` | `/model/ideas` (30 min) | Everything tried on the pricing model over past seasons, held to the live model on one scoreboard: the new ideas, each live part taken away in turn, the ones that need building first, and what was tested before the scoreboard. A row opens onto its whole scoreboard and who it helps; the open one is in the URL (`?idea=`). Linked from the Model page |
| `/model/versions` | `/model/versions` (30 min), `/status` | The pricing model's numbers fitted again on every season stored. Which ones are in force, with **Go back**; a **Refit** button (the `model_refit` pipeline, which also runs by itself); and every refit with how it did against the version in force on seasons it had not seen, whether it passes, how far its trial on new games is, and **Adopt**, which puts one that passes live without the wait. A row opens onto its trial, its whole scoreboard and the numbers it moved; the open one is in the URL (`?version=`). Linked from the Model page |
| `/pipelines/:name` | `/status`, `/read/points` (30 s) | One pipeline: what the registry says about it (trigger, cron job, gates, dependencies), a summary over its newest runs, a duration chart, and the runs, each with why it went wrong in a few words and a link to its error in Sentry. moxie keeps single runs for 30 days (`src/lib/runs.ts`); without it the page shows only what the registry says. Linked from every row of the Data page; `?limit=50\|100\|200` is in the URL, so a page can be shared. Below the chart, the quality checks that judge what the pipeline writes, each with its newest result |
| `/quality/runs/:runId` | `/read/points`, `/quality`, `/players` | One run: every check's outcome, failures first and opened, each with its definition and, for a consistency check, the offending rows it kept; a check removed from the code since keeps its result. Older / Newer step through runs |
| `/latency` Latency | `/read/totals`, `/read/metrics`, `/read/points` (60 s) | How long requests take, read from the metric `api.request` that every service sends: the services side by side, every route of all of them (the 25 costliest, then the rest), and whatever else they time in ms. `?service=` is one service's own. The backend's requests are also split into where the time went (ESPN, the NBA, Claude, Postgres, our own code, the trip to the browser), with how many people used each route, and on its own page above them the questions it asked the features service: how many, how fast, and why the newest had no answer. 7d and 30d are added up from the daily totals (`ops.metric_days`), which don't know who asked or where the time went: a month of requests is too much to read on the database that the app answers from. moxie decides which it is and says so (`read`), and stops any read after 5 seconds |
| `/latency/route?method=&route=` | `/read/totals`, `/read/points` (60 s) | One route: p50 and p95 over the window, its slowest requests and, for the backend, where their time went |
| `/messages` Messages | none: the type registry on GitHub, read by the browser (on open, and with R) | Every message that crosses a service: a drawing of who talks to whom, each contract with its readers, the commit each pins and what that has missed, and every message and call, by contract, program or search (`?doc=`, `?who=`, `?view=calls`, `?q=`). Nothing of it is kept here. The contracts and the table of who may read them come from [typestry](https://github.com/court-vision/typestry)'s `catalog/`, and which messages a reader uses from what its CI found in its code (`uses/` there), so a new contract or reader shows without a deploy. The registry is public and is never sent the pipeline token (`src/lib/registry.ts`) |
| `/messages/:document/:name`, `/messages/:document/calls/*` | the same | One message: its fields, words or cases, who sends it and who reads it, in which calls, and which of its fields are new since a reader's pin. One call: its address, or that it is a command, who makes it, and what it takes and answers written out |
| `/metrics/:service/:name` | `/read/metrics`, `/read/totals`, `/read/points` (60 s) | One metric: when it becomes an alert, its points by day and by subject, the reasons the others gave, and its newest points with their labels. `?window=` and `?show=failed\|refused\|ok` are in the URL |
| `/website` Website | `/read/totals` (60 s) | Who opens courtvision.dev: visitors by day, where they came from, their countries and devices, the pages they open, how fast those are for them (the web vitals, at three in four visits), how many take each step from a look as a guest to a first move, and who uses the app and which desks. Countries and speeds reach back 30 days at most. `?window=7d\|90d` is in the URL (30 days without it) |

**Look.** The dashboard is built like one of the frontend's desks: the same bar (the scoreboard logo in the theme's colors with COURTVISION, the tabs and the menu of the other pages, refresh, the theme picker), the same status line (keys, and what each service is running), the same twelve themes in light/dark pairs (Neutral first and the default, the logo's black, white and gray; T swaps a theme for its pair; Harvest and Hearth bring their fall leaves, Peppermint and Evergreen their Christmas trim: lights under the bar, snow, trees and presents above the status line) and the same type (Geist, Geist Mono, the Chakra Petch wordmark, and the faces Chalk, Blacktop, Harvest, Hearth, Peppermint and Evergreen set; the Christmas pair also sets a display face, Berkshire Swash, for the tabs and a page's title, and the Neutral pair sets Chakra Petch). The token page (no token yet) wears the neutral logo, as the frontend's sign-in does. Pages are made from `src/components/blocks.tsx` (head, stat tiles, ruled blocks, chips, rails, popovers) styled by CSS modules in the desk tokens; Tailwind is there for its preflight only, as in the frontend.

Nothing of the look is kept here. `dashboard/scripts/take-look.ts` downloads the frontend's own files at the commit it names, into `dashboard/src/from-frontend/` (git ignores it): the stylesheet with the tokens and the shared primitives, the theme list, the logo, the fall leaves and the tooltip. `bun run dev`, `build`, `typecheck` and `test` run it first, and it downloads nothing while the folder already holds that commit; a bare `bun test src` needs one of those to have run. To take a newer look, set `COMMIT` there to a newer commit of [the frontend](https://github.com/court-vision/frontend). A theme's face is an @fontsource package named in `src/index.css` and imported in `src/main.tsx`, where the frontend's `fonts.ts` uses next/font (the build check fails on a face the stylesheet uses and `index.css` does not name).

The rest of `src/desk/` (frame, theme store, picker, Christmas trim) is this dashboard's own, since the frontend's use Next.js and zustand.

**Tooltips.** A tooltip is a plain `title`, as in the frontend: the one `<Tooltip>` in `DeskFrame` shows it in the theme's own box and keeps the browser's away. An SVG shape has no `title` attribute, so it says it in `data-tip`.

### Running Tests

```bash
source .venv/bin/activate
pytest                        # Run all tests
pytest -m "unit or api"       # Without a database
pytest --cov=pipelines        # With coverage
pyright                       # What is sent to the features service and read from it
ruff check .                  # What this service may not do (ruff.toml)
```

The integration tests need a Postgres in `DATABASE_URL` and the backend's checkout beside this one: they make their tables from
its migrations (`tests/schema.py`), so a column or a word that production refuses is refused there too. The database must be
their own. One that an older checkout filled has tables that the migrations don't know: drop it once and make it again. CI runs
every test on every pull request.

## API Endpoints

All `/v1/internal/*` endpoints require the `Authorization: Bearer <PIPELINE_API_TOKEN>` header, and are on the private port only.

### Pipeline Triggers

| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/internal/pipelines/` | List all registered pipelines |
| `POST` | `/v1/internal/pipelines/post-game` | Run a past night again, a backfill: `?date=`. The durable flows do it, as a plan of its own (Plans, below), and the answer comes as soon as they have it. Refused until the night has closed, 503 when the flows can't be told. A game night runs by itself |
| `POST` | `/v1/internal/pipelines/live-stats` | By hand: read tonight's games that have begun or tip within half an hour. The live loop itself is gofer's clock, which names its games to `/v1/internal/live-games/nba` (below); both answer the same |
| `POST` | `/v1/internal/pipelines/daily-player-stats` | Individual: player game stats |
| `POST` | `/v1/internal/pipelines/cumulative-player-stats` | Individual: season totals |
| `POST` | `/v1/internal/pipelines/player-advanced-stats` | Individual: advanced metrics |
| `POST` | `/v1/internal/pipelines/player-ownership` | Individual: ESPN ownership % |
| `POST` | `/v1/internal/pipelines/player-rolling-stats` | Individual: rolling averages |
| `POST` | `/v1/internal/pipelines/team-stats` | Individual: team-level stats |
| `POST` | `/v1/internal/pipelines/game-schedule` | Individual: NBA game schedule |
| `POST` | `/v1/internal/pipelines/game-start-times` | Individual: game tip-off times from the NBA schedule feed. `?source=cdn` (default; falls back to `static/schedule_raw{YYYY}-{YYYY+1}.json`) or `?source=static`; `?include_preseason=true` is honoured only with `DEVELOPMENT_MODE=true`. Run daily by the Source flow's `schedule-sync` (Durable flows, below) |
| `POST` | `/v1/internal/pipelines/daily-matchup-scores` | Individual: ESPN matchup scores |
| `POST` | `/v1/internal/pipelines/lineup-alerts` | Individual: email lineup alerts, by hand (the backend does it a team at a time) |
| `POST` | `/v1/internal/pipelines/player-profiles` | Individual: player profile data |
| `POST` | `/v1/internal/pipelines/preseason-market` | ESPN's draft ranks, ADP and projections for the coming season (Aug 15 – Oct 31). The trigger runs a chain: `player-profiles` first (new players need their `nba.players` row before the snapshot can attach ESPN's line to them), then `preseason-market`, then `cv-projection`; each runs whatever the previous one did. Run daily by the Calendar flow's `preseason-market` job (Durable flows, below) |
| `POST` | `/v1/internal/pipelines/cv-projection` | Court Vision's own projection (`nba.player_projections`, `source='cv'`): three seasons of history, ESPN's line, the curated adjustments. The pricing engine in the features service works every line out (`POST /v1/preseason`, asked through `services/clients/engine_client.py`): this pipeline reads the inputs (`services/facts/projection_inputs.py`), sends them with the fitted coefficients (`static/cv_projection_coefficients.json`), and stores the published lines under its own run. No other model stands behind it: when the engine can't answer, or answers with anything but every player in the league (projected or named as having nothing to project from), the run fails and the snapshot published before stands. Same window as preseason-market; `?force=true` runs outside it. Also run by the projections editor after every save |
| `POST` | `/v1/internal/pipelines/injury-report-history` | The NBA's 5:30 PM ET injury report of every day of a regular season with a game, and of the day before (no playoffs), from the league's own archive (`nba.injury_reports`, `nba.injury_report_lines`): who was listed as what, back to 2019-20. The pricing engine's replay reads it (features `engine/src/replay/`); no price does. Manual: with no `?seasons=2024-25` it loads every season, in about ten minutes, and it is run again after each season. A day that is stored is not read again unless `?force=true` (but for one the reader could not read), so a run that stopped is finished by the next, and a report read once stays when a later read finds nothing |
| `POST` | `/v1/internal/pipelines/season-history` | One row per player per season in `nba.player_history`, what the projection is built from. Manual: repeat `?seasons=2012-13&seasons=2013-14…` to backfill; with none, the season just finished |
| `POST` | `/v1/internal/pipelines/nfl-week` | Football's players (`nfl.players`: team, how he is today), schedule (`nfl.games`) and ESPN's own projections of this week and the ones ahead (`nfl.week_reports.espn_line`), from ESPN's fantasy API. Two seconds, and a row that says nothing new isn't written, so it can run every hour. No job runs it yet |
| `POST` | `/v1/internal/pipelines/nfl-stats` | What happened in football, from [nflverse](https://github.com/nflverse/nflverse-data)'s nightly files (CC-BY 4.0: a page that shows the numbers credits them): every line, snap share, score and betting line of the season, and before each game the rosters, depth charts, injury and practice reports (`nfl.player_weeks`, `nfl.games`, `nfl.week_reports`). The whole season each time, in some ten seconds. `?seasons=2012&seasons=2013…` loads past ones, ESPN's projections since 2019 included: two minutes for all of them, by hand and once. `scripts/nfl_history.py` writes the same rows to files, which the football model is fitted on. No job runs it yet |
| `POST` | `/v1/internal/pipelines/mlb-facts` | Baseball, all of it from ESPN's fantasy API: the players (`mlb.players`), the schedule (`mlb.games`), who ESPN says starts on the mound and when it said so (`mlb.starters`), its projection of the rest of the season (`mlb.projections`: ESPN keeps no old one, so a day this doesn't run is lost) and every player's line of his team's last four games (`mlb.player_games`). Three seconds, and a row that says nothing new isn't written, so it can run every hour. `?seasons=2025&seasons=2026` reads every line of those seasons instead, from 2019 on: about a minute each, by hand, and also after more than three missed days. No job runs it yet |
| `POST` | `/v1/internal/pipelines/live-projection` | The live projection (`nba.player_projections`, `source='cv_live'`): every player's line for each game his team has left, repriced each morning of the season in three parts (what he does per minute, his minutes by who is out around him and how close each plays to his position, his newest games counting for more in the games just ahead, fewer of them in his first games back from an absence, the chance he plays each game: by how many he has just missed, how far down the bench he is, whether it is the second night of a back-to-back, and what the injury feed says of that game and no other). One row per player a day: his rest-of-season line, the games he is expected to play from here, and in `raw` the timeline and his per-minute lines (`rates` over the rest of the season and, when the coefficients have near rates, `near.rates` for what he does now) that price any window of days. The pricing engine in the features service works every number out (`POST /v1/morning`, asked through `services/clients/engine_client.py`): this pipeline decides when a morning may be built, asks for it, and stores the engine's rows under its own run. No other model stands behind it: when the engine can't answer, or answers with anything but the whole morning asked for, the run fails, nothing is replaced, and the morning's next look asks again. No job of its own: the Morning flow, and the `daily-rankings` route, run it first. It reads the season's notes with the feed (`scope='season'` rows of `nba.projection_adjustments`, written in the projections editor): a note's return date is believed over the feed's, its minutes and usage replace the model's for as long as it holds, and a note past its review date is not applied. Keeps the day's snapshot once stored and waits (until 10 AM ET) for last night's box scores from the night's batch (lines the live run wrote at each final do not count); a game of the day already final (its lines in) counts as played, and its teams' games ahead start the next day; `?force=true` rebuilds it, and so does saving a note. The coefficients are the engine's: the file it carries, or the refit of it that is adopted (`model-refit` below) |
| `POST` | `/v1/internal/pipelines/daily-rankings` | The morning's chain: `live-projection`, then Court Vision's two standard boards (points and 9-cat, built by the backend on that projection) and ESPN's ranks that morning into `nba.daily_rankings`, one row per player per board per source per day. Once the boards are stored it starts `model-score` in the background. Each day's run is the Morning flow's (`/v1/internal/flows/mornings/{day}/look`, below); this route skips outside the regular season and once the day is stored, and waits (until 10 AM ET) for last night's box scores, for the season-stats batch that writes them to finish, and for the projection. `?force=true` rebuilds today's rows. No `?date`: a past morning's board cannot be rebuilt, and a run between midnight and 3 AM ET, while the backend is still on yesterday, stores nothing |
| `POST` | `/v1/internal/pipelines/analyst` | The analyst: reads the stored news about a short list of players (picked by fixed rules: a note of its own due, a status change, a new injury, availability, lineup or transaction item, a prominent teammate out or back, minutes far from the projection's, the day's widest gaps against ESPN's rank), one call to the backend per player, which owns the model and the month's budget. A proposal that cites no stored item or sits outside its bounds is refused; one that passes becomes the analyst's note (`scope='analyst'` in `nba.projection_adjustments`), and every read is logged in `nba.analyst_reads`. Then the morning's projection is built again with those notes applied and the backend's boards are built on it. The pricing engine builds both the morning the screen reads against (asked before the reads, so a morning it can't build costs none of them) and the pair stored after them (`POST /v1/morning`); when it can't answer, the run fails, the day's projection stays as it was, and the next run takes it up without asking for a read again. What the rules and a read's packet say of the season (what a player usually plays, his last five games' minutes, how many of his team's games he has missed in a row, his team's regulars, the games it has left) is the engine's own reading, which comes with that first morning (`"reading": true`), and a morning whose reading is missing, contradicts itself (a regular listed twice or at odds with his own record, a player expected to play for a team with no game left) or leaves a projected player out is no morning. Live (`ANALYST_LIVE`, the default) they replace the day's own (`source='cv_live'`, boards `source='cv'`), so a note counts from the morning it is written, and the same morning without the notes is kept beside them (`source='cv_live_shadow'`, kept a week; boards `source='cv_plain'`). With `ANALYST_LIVE=false` it is in shadow: the projection with the notes is the one kept beside (`cv_live_shadow`, boards `cv_shadow`), the live projection reads the `season` scope alone and nothing a user sees reads any of it. Either way a note written by hand wins wherever a player has both. No job of its own: the Morning flow runs it once the day's projection and boards are stored, and again until a run has succeeded. A player whose facts are the ones his last read saw is not read again. Returns at once; `?wait=true` waits for the run |
| `POST` | `/v1/internal/pipelines/model-score` | How the pricing model did (`nba.model_scores`): every night of the season with stored `cv_live` rows and no score yet, and the last three days' again while the NBA still corrects them, judged on the lines of its own morning, of the week before's and of the one four weeks before. A night counts once the box-score batch has written every game of it, or after three days on the games it has. This reads the facts (the stored rows, the box scores, ages, each player's average so far); the pricing engine prices the rows and adds up the misses (`POST /v1/morning/score`). The morning's own lines are also kept whole, a player a night, with what he did and what each step of the model made of him (`nba.night_lines`); nights stored before the steps were are filled in after the run, oldest first. No price depends on it. No job of its own: the Morning flow runs it once the day's boards are stored (the `daily-rankings` route starts it in the background), and a morning that failed is made up by the next. `?force=true` scores the season again |
| `POST` | `/v1/internal/pipelines/model-refit` | The pricing model's 140 or so fitted numbers, fitted again on every season stored since 2019-20 (`nba.model_versions`). The pricing engine does the work (`POST /v1/refit`): it fits them all, prices each season again on numbers fitted without it, and holds that to the version in force on the Ideas page's scoreboard. No price changes: one that passes is tried on new games first (`model-trial`), and one that does not is never priced from. It starts by itself after the morning's scores, when the engine carries a file nobody refitted, 28 scored nights after the newest refit, or 14 when something has been wrong with the lines for weeks (`services/facts/model_tuning.py`), and from the Refits page. A few minutes, and the run fails with nothing stored while the engine is at another refit |
| `POST` | `/v1/internal/pipelines/model-trial` | The newest refit that passed, beside the numbers in force on the nights since it was made, which neither had seen (`POST /v1/refit/trial`: both price the mornings as they were saved, and are scored on what happened). After seven nights it is adopted, the engine is poked and the owners get one email; or its points, minutes or chances were worse by 0.2% or more and by twice what luck does, and it never goes live. It starts by itself after the morning's scores, on each morning with a night to try. Adopting another version by hand, or going back from the one in force, ends it for good |

All individual trigger endpoints accept an optional `?date=YYYY-MM-DD` query param for backfills. Five of them read a source that only says how things stand now (`only_now` in their `PipelineConfig`: `cumulative-player-stats`, `player-advanced-stats`, `team-stats`, `player-ownership`, `daily-matchup-scores`). Last night's date is taken until the next day's games begin; an older one is skipped and stores nothing, since it would get today's numbers. A backfill of a whole night leaves those five out of its plan from then on.

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/pipelines/deploy` | Nightly production deploy: GitHub `repository_dispatch` (`nightly-deploy`) to the backend and data-platform repos. `?service=backend\|data_platform` limits it to one. Nothing calls it today. Answers **502** `{"status":"error","error_code":"DEPLOY_DISPATCH_FAILED","data":{...}}` when any dispatch fails |

### Durable flows

What a game night, a morning and the calendar do is run by objects of gofer's `flows` service on Restate (Backboard row `restate-flows`). Each asks a step route here what there is to do now; a look does **one** thing (runs one pipeline, say) and answers when to look next, what it sets the time of, and whether the pricing engine should price again. A pipeline run from its own route is no flow's, so the route pokes the engine when it wrote what the engine reads (`services/clients/flows_client.py`). The messages are in `schemas/flows.py`, part of this service's contract.

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/flows/nights/{night}/look` | A game night: the next `POST_GAME` pipeline that is due, or the time one is, or the night's close with its sweep (`services/steps/night_flow.py`). First asked when live stats says the night is over, and at the window's estimated opening if it never does. From `FROM` in `services/steps/plan_times.py` on, a night is a plan (the `plans` routes), and a look at one only passes its time on |
| `POST` | `/v1/internal/flows/mornings/{day}/look` | A day's rankings: the projection and boards, then the scores of the nights since, then the analyst (`services/steps/morning_flow.py`). First asked at the day turn, and again when the night's game logs are stored. From the same date on, a morning is a plan too |
| `POST` | `/v1/internal/flows/plans/{plan}/{day}/read` | What a night (`plan` is `night`, `day` the game night), a morning (`morning`) or a past night run again (`backfill`) has to run: its pipelines, each with the ones it comes after, the hour from which it goes ahead without them, the hour its source has it, and its own tries; or when to ask, while the games are on (`services/steps/plans.py`) |
| `POST` | `/v1/internal/flows/plans/{plan}/{day}/run` | One of those pipelines, run now, and how it went in one word: `done`, `not_ready` (its source doesn't have it yet, with a time when it knows one), `failed` or `busy`. A `done` with a time stored what there was and has more then. When it is run again is gofer's to say |
| `POST` | `/v1/internal/flows/calendar/{job}/look` | `day-turn` (3:05 AM ET: the engine prices the new day, and the day's morning and night get their times), `data-quality` (7 AM ET), `preseason-market`, `playoffs` (`services/steps/calendar_flow.py`). `pre-game` does nothing any more: a team's daily actions and lineup are the backend's, a team at a time |
| `POST` | `/v1/internal/flows/sources/{source}/look` | An outside source on gofer's beat (`availability`, `news`, `profiles`, `schedule`): its pipeline runs, and the answer is everything in the tables that changed since the last look, whoever wrote it (live stats, a news claim, a run by hand): whether the engine prices again, the late scratches, the news reader's time, after a moved game this service's times that rest on a tip-off, and `came_in`, which the flows take to the backend: the verdicts, the news about players and that the schedule moved. Whose teams that is about is the backend's to say. The answer's `mark` says how far it has passed on, and comes back with the next look (`services/steps/source_flow.py`) |
| `POST` | `/v1/internal/flows/leagues/{league}/look` | A fantasy league that somebody here has a team in, by its id: ESPN is asked whether it has changed since our copy of it (nearly always an empty answer), and what has is stored: one read for every team in the league (`league.league_copies`, and each fantasy day's rosters in `league.league_copy_days`) and one for its free agents. The answer says when to ask again (in seconds while somebody has the league open) and which version our copy is at, which the flows hand to the live wire for the open pages. Every half hour a day of the copy is held against a live read, and a difference is logged as `league_copy_off` and fails the metric `league.copy`, which also alerts once no league has been looked at for three hours (`services/steps/league_flow.py`, `services/facts/league_copy.py`) |
| `POST` | `/v1/internal/flows/news-reader/look` | One run of the news-claims reader, and its next look while it left work (`services/steps/news_reader_flow.py`) |
| `POST` | `/v1/internal/flows/timers` | Every time that is set, read from the database: the flows service asks when it starts and sets the ones it doesn't hold (`services/steps/flow_timers.py`) |
| `POST` | `/v1/internal/engine/reprice` | Have the pricing engine price again, for a change made by hand in the database: the Model page's Reprice now |

### Background Job Status

| Method | Path | Description |
|---|---|---|

### Dashboard

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/` and any path outside `/v1`, `/assets` | None | The React dashboard (public port only; `core/spa.py`). Client-side routes all get `index.html` |
| `GET` | `/assets/*` | None | Its content-hashed bundles and fonts, cached as immutable |
| `GET` | `/v1/dashboard` | None | Redirects to `/`, where the Jinja dashboard used to be |
| `POST` | `/v1/dashboard/sign-in` | `DASHBOARD_KEY`, as `{"key"}` | A cookie that no script can read, which every route marked Sign-in asks for (`core/dashboard_auth.py`) |
| `POST` | `/v1/dashboard/sign-out` | None | Takes it back |
| `POST` | `/v1/dashboard/pipelines/{name}/run` | Sign-in | Run one pipeline (`?date=` for a backfill, `?force=true` past its own gate). This and the three below are handed on to the private server (`api/v1/by_hand.py`), and answered when it has |
| `POST` | `/v1/dashboard/nights/{night}/run` | Sign-in | Run a past night's post-game pipelines again: the durable flows do it, one after another |
| `POST` | `/v1/dashboard/quality/run` | Sign-in | Run every data check |
| `POST` | `/v1/dashboard/engine/reprice` | Sign-in | Have the pricing engine price again |
| `GET` | `/v1/dashboard/status` | Sign-in | What the registry says of each pipeline and whether it is running now (its lock is held). How the runs went is moxie's to say |
| `GET` | `/v1/dashboard/services` | Sign-in | Running version, environment and uptime of this service and the backend |
| `GET` | `/v1/dashboard/freshness` | Sign-in | What date each pipeline's table runs through, when it was last written, and a verdict (`fresh`, `stale`, `idle`, `empty`, `unjudged`, `error`) against the game days in `nba.games` — the schedule, never the results, so a failed batch cannot move its own mark (`services/pages/freshness_service.py`) |
| `GET` | `/v1/dashboard/projections` | Sign-in | Every projected player: the statistical line, ESPN's, the blend and the final line, his live adjustment, and where the final line ranks in standard points and standard 9-cat beside ESPN's ranks. The pricing engine works the lines out from the pipeline's own inputs (`POST /v1/preseason`), so the page reflects a save at once; `unpublished` counts the players the published snapshot has not caught up with. 503 when the engine can't be asked. In season each row also carries `live` (his line in this morning's live projection) and `note` (his live season note, with how it stands today) |
| `POST` | `/v1/dashboard/projections/preview` | Sign-in | One player's final line and ranks under a proposed adjustment (or with none). Writes nothing. The pricing engine works out both leagues, as it stands and with the change in place; 503 when it can't be asked |
| `PUT` | `/v1/dashboard/projections/{player_id}/adjustment` | Sign-in | Save a new version of the player's adjustment (the old one is kept, superseded), then run `cv-projection` |
| `DELETE` | `/v1/dashboard/projections/{player_id}/adjustment` | Sign-in | Retire the live adjustment (kept, marked retired), then run `cv-projection`. 404 when there is none |
| `GET` | `/v1/dashboard/projections/{player_id}/adjustments` | Sign-in | Every version of the player's adjustment and of his season note this season, newest first |
| `POST` | `/v1/dashboard/projections/note/preview` | Sign-in | One player's live projection this morning as it stands and under a proposed season note (or with none): his line, the games he is expected to play from here, and the stretches they are averaged over. A line, not a rank. Writes nothing. The pricing engine prices both sides (`POST /v1/morning/try`); 503 when it can't be asked, 404 for a player the live projection does not carry |
| `PUT` | `/v1/dashboard/projections/{player_id}/note` | Sign-in | Save a new version of the player's season note (a return date or a season written off; minutes and usage that hold through a date or until a teammate plays; evidence, confidence, a review date, two weeks on by default). His preseason adjustment is not touched. Then run `live-projection` forced, so the day's snapshot is rebuilt with it |
| `DELETE` | `/v1/dashboard/projections/{player_id}/note` | Sign-in | Retire the live season note (kept, marked retired), then rebuild the day's live projection. 404 when there is none |
| `GET` | `/v1/dashboard/projections/{player_id}/news` | Sign-in | The player's stored news of the last three weeks, newest first: what a season note can cite as evidence |
| `GET` | `/v1/dashboard/projections/analyst` | Sign-in | The analyst's morning digest (`?day=`, the newest morning with reads when omitted): every read with why the player was picked, what it came to, the note it left and the items it rests on, what it says against a note written by hand, the player without the analyst's notes beside the same player with them (`in_shadow` says which of the two everybody saw that morning), the widest moves between the two points boards, and the month's spend on reads from the backend's ledger. Runs nothing |
| `GET` | `/v1/dashboard/model` | Sign-in | How far off the pricing model's lines were over the last `?days=` (the season when omitted), on lines stored `?ahead=` 0, 7 or 28 days before each night: points, minutes and every stat, whether they ran high or low and how much of that luck could be, how often players given each chance to play did, the same by group, night by night, and what has been wrong for long enough to call out (`services/facts/model_scores.py`) |
| `GET` | `/v1/dashboard/model/nights/{game_date}` | Sign-in | One night, player by player: every price his game had that day (`nba.night_prices`; the morning's stored line alone for a night whose prices were not kept) and what he did, the widest miss of the last price first. 404 for a night with no score |
| `GET` | `/v1/dashboard/model/lines` | Sign-in | Projected against actual (`services/pages/model_lines.py`): every scored night of the season, summed over the players who played, for fantasy points, minutes and every stat; the same after each step the engine builds a line in, with the ideas behind the step; and what went live in the model between two nights |
| `GET` | `/v1/dashboard/model/lines/nights/{game_date}` | Sign-in | The same for one night, player by player (`nba.night_lines`). 404 for a night with none |
| `GET` | `/v1/dashboard/model/lines/players/{player_id}` | Sign-in | And for one player's nights this season. 404 for a player with none |
| `GET` | `/v1/dashboard/model/status-chances` | Sign-in | The chance to play that prices use for each injury status, for regulars and for everybody else (`services/facts/status_chances.py`): from the newest refit in use, or the one set by hand where too few had the status. How many it rests on, and how the refit did against the hand-set chances. Fits nothing |
| `GET` | `/v1/dashboard/model/ideas` | Sign-in | What has been tried on the pricing model: every idea with its runs on past seasons, each held to the model that was live, on one scoreboard, and what was measured before there was one. The engine's build carries the list and the log (`POST /v1/experiments`, the features repo's `engine/experiments/`), so nothing is stored here (`services/facts/model_ideas.py`). 503 when the engine can't be asked |
| `GET` | `/v1/dashboard/model/versions` | Sign-in | Every refit of the pricing model's numbers (`nba.model_versions`, `services/facts/model_versions.py`): how it did against the version in force when it was fitted, what it moved, whether it passes, and which one the engine prices from now, and how the one on trial is doing on new games. A refit counts only for the file of numbers the engine's build carries, which the engine is asked for: 503 when it can't be |
| `POST` | `/v1/dashboard/model/versions/{id}/adopt` | Sign-in | Have the engine price from that version, and tell it to price again. 404 for one there is none of; 409 for one that does not pass, one that did harm on new games, one of an older model, and the one in force |
| `POST` | `/v1/dashboard/model/versions/{id}/drop` | Sign-in | Go back from the version in force to the one adopted before it, or to the numbers the engine was built with. 409 when it is not the one in force |
| `POST` | `/v1/dashboard/read/{now,metrics,totals,points}` | Sign-in | What our services measure, handed on to [moxie](https://github.com/court-vision/moxie)'s `/v1/read/*` with the token between services, and its answer as it is (`api/v1/measured.py`). This service keeps, reads and adds up none of it. The shapes are moxie's contract, which the page reads through typestry (`typestry/metrics`), and what each page asks is in its `src/lib/` file: `metrics.ts`, `services.ts`, `hardware.ts`, `timings.ts`, `questions.ts`, `website.ts`, `runs.ts`, `timeline.ts` and `quality.ts`. 502 when moxie doesn't answer, 503 when `METRICS_URL` or `METRICS_TOKEN` isn't set |
| `GET` | `/v1/dashboard/quality` | Sign-in | The checks in the code: `name`, `severity`, `group`, `table`, `against`, `pipelines`, `failure_message` and `sql` of each. What each run found is in moxie's points |
| `GET` | `/v1/dashboard/players` | Sign-in | The names of up to 100 players (`?ids=`), as `{id: name}`: a point keeps ids only |

### Live plays

| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/internal/live-games/{sport}` | The games of a sport (`nba`) to read live, tonight and in the next two days: when each starts and how it stands, and where the night stands once a game of it has begun (`services/steps/live_games.py`, `schemas/live_stats.py`, part of this service's contract). gofer's clock times its reads by it |
| `POST` | `/v1/internal/live-games/nba` | Read the box scores of the games named (`{"games"}`) and answer with how each game stands, the night's sheet, the games whose plays are due (`plays_due`) and where the night stands. A game that is stored for good or was moved to another day isn't read. No times are kept here: gofer's clock says when |
| `POST` | `/v1/internal/live-plays` | Read the play-by-play of the games named (`{"game_date", "games"}`), keep it (`nba.game_plays`, `services/facts/game_plays.py`), and answer what changed since the last read: new plays, corrected ones and the ones the NBA took back, each game under the revision it leads to (`schemas/live_plays.py`, part of this service's contract). gofer asks for the games a live read's answer named in `plays_due`, beside that call's own beat, and hands the changes to the live wire. `plays_due` names at most 6 games a look, in turn, and none for a while after the NBA refused a read (15 s, doubling to 10 min): the live box scores come from the same server and go first. A game whose file can't be read is named in `unread`; the status is `error` only when that is all of them |

After a night the `game-plays` pipeline reads each of its finals again for the NBA's corrections (and after the next two nights with games), and fills in any finished game of the season whose plays are missing or stop short.

### Night prices

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/night-prices` | Keep what the pricing engine says now of tonight's games (`nba.night_prices`, `services/facts/night_prices.py`): each player's first price of the day, then each one a point or 5% of chance away from the last one kept, until his game tips off. gofer calls it after every `engine-rerun` that published new prices. Nothing is asked of the engine before the morning's projection is stored; once every game of the day has begun the answer carries `rest_until`, when the next day begins, and gofer does not call before then. 503 when the engine did not answer |

### Data Quality

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/internal/quality/run` | Run SQL data quality checks |

Three groups of checks run together, one scalar query each (`0` rows offending passes):

| Group | What it asserts | Severity |
|---|---|---|
| Structural | One table at a time: required fields, references, ranges | Mostly critical (a critical failure alerts at once) |
| Consistency | One table held against another, over the last 7 game nights that are due (a night is due once its 6 AM ET deadline has passed): season totals and rolling averages against the game log, team records and game scores against the schedule, live players against settled game rows. `services/checks/consistency_checks.py` | All warning until they have run against a live season |
| Timing | Each pipeline ran when a run was due: the live and post-game batches for the last due night (the consistency checks' night) when it had games, and nothing when it had none, however recent the last night with games; a pipeline on a daily or faster cron job in the last 24 hours. No check for one nothing schedules (`season_history`, `injury_report_history`, `nfl_week`, `nfl_stats`, `mlb_facts`), one that runs only when the nights call for it (`model_refit`, `model_trial`), or the schedule's (`game_start_times`, whose daily read falls in the check's own hour). A team's daily actions and lineup, scheduled pickups, Dime's asks and Dime's check-ins run on the backend, so `job.run` watches them (see [Alerting](#alerting)) | Warning |

A failed consistency check keeps its first 5 offending rows in `details.sample`, so the run page can say which player and which night. Facts about one night (a score, a game link) stay failing until repaired or 7 days old; running totals (season stats, team records, rolling averages) are judged on their newest row, so last night's lag is red this morning and gone once the table catches up. To replay them over past nights, build them with a pinned window: `build_consistency_checks(through=date(2026, 4, 12))`.

A game night's rows in `nba.games` that are not final are reported by two checks: `games_final_after_game_night` for the regular season and `games_outside_regular_season_final_after_game_night` for the play-in, the playoffs and the Cup final. The nightly `game_schedule` pipeline fetches regular-season results only, so the second is expected to be red through the postseason (those rows wait for Monday's `schedule-sync`) until that pipeline fetches the rest; kept apart, it does not bury a regular-season miss.

### Webhooks (public port)

| Method | Path | Auth | Description |
|---|---|---|---|
| `POST` | `/v1/webhooks/railway` | `RAILWAY_WEBHOOK_TOKEN` (a custom header on Railway's webhook) | Railway's project webhook: a deploy that failed, crashed or ran out of memory is a push to the owners. Answers without a database connection. See [Alerting](#alerting) |

### Health

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | Service info |
| `GET` | `/ping` | Liveness only; never touches the database. On the public port it answers for both processes (503 when the private one refuses, or answers with an error), and is Railway's health check |
| `GET` | `/health` | Readiness: `200 {"status":"ok",...}` or `503 {"status":"degraded",...}` with `service`, `version`, `environment`, `uptime_s` and `checks` (`database` gates; `calendar` is informational; the public port adds `private_server`, which also gates). What gates is also the metric `health`, which alerts after two failures in a row (see [Alerting](#alerting)). The watcher goes by the status code; CI asserts `.status == "ok"` |
| `POST` | `/hardware`, `/hardware/database` | A reading of how much memory and processor this service's container takes, and Postgres's, sent to the metrics proxy. gofer's clock asks every five minutes, with `METRICS_TOKEN` as a bearer. On the private port only; answers 204 |

## Pipeline Architecture

### Execution Model

Every pipeline extends `BasePipeline` and implements a single `execute(ctx)` method. The base class handles everything else:

1. **`pipeline.run()`** — async entry point; delegates to `asyncio.to_thread(_run_sync)` so blocking I/O never stalls the event loop
2. **`_run_sync()`** — opens a thread-local DB connection, takes the execution lock, instantiates a `PipelineContext`, calls the lifecycle hooks, releases and closes
3. **`execute(ctx)`** — the pipeline's logic: fetch from external APIs, transform, upsert to PostgreSQL

### Execution Locks

A pipeline runs once at a time, guaranteed by a PostgreSQL **advisory lock** keyed on its name (`core/locks.py`), held for the duration of the run.

The looks' `PipelineRun.is_running()` check is the cheap filter — it stops a look starting work already in flight — but it reads and then acts, so two triggers 200 ms apart both pass it. `pg_try_advisory_lock` makes the check and the acquire one operation, and it never waits: a losing trigger returns at once with `status: skipped`, writes no `pipeline_run` row and raises no alert. `allow_concurrent=True` in `PipelineConfig` opts out.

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
| `POST_GAME` | Once every game is final and stored, then as ESPN's batch lands (to ~4:30 AM ET) | the Night flow, or the night's Plan from its first date on (reported as `post-game`) |
| `PRE_GAME` | By hand only: a team's daily actions and lineup are the backend's | none (`team-looks` are the backend's) |
| `LIVE` | Every 5 s for each game, from half an hour before its tip until it is stored | `live-stats`, on gofer's `clock` |
| `SCHEDULED` | Its own time or beat (`cron_job` in its config) | the Morning, Calendar, Source and news-reader flows |

### Plans

A night's and a morning's pipelines as a list, which gofer's `Plan` runs through (its README, "Plans"). What a pipeline needs is in its config, and nothing else in this service orders, times or counts it:

| Field | What it says |
|---|---|
| `plan` | whose list it is on: `POST_GAME` pipelines are the night's by themselves, a morning's say so |
| `depends_on` | the pipelines of the same list that it comes after |
| `without_them_at_et` | from then on it goes ahead without them |
| `earliest_run_time_cst` | the hour its source has the night's data |
| `tries`, `retry_minutes` | when it may fail only so often, or is to rest longer than usual after a failure |
| `reprices`, `moves_games` | what follows from a run: the pricing engine prices again; the games' times are read again if one moved |
| `only_now` | its source has no past (ownership, the season's totals), so it isn't run for a night once the next games have begun |

Whether its source has the night's data yet is the pipeline's own to say, by raising `DataNotReady` when it is run by a plan (`ctx.unasked`): `daily_matchup_scores` asks ESPN which scoring period it has closed, `live_projection` waits for the box scores. Nothing of a plan is stored here: a run by hand and a backfill never count for one.

A past night is run again from the Data page (Night, beside the post-game pipelines), which starts the plan `backfill/2026-12-20`. It is the night's list without what is `only_now`, which still counts until the next games have begun: the morning after, a backfill is the whole night. Each run gets the night as `ctx.date_override`, so it writes over what is stored; only those that are `only_now` are run just as the night runs them, and wait for its game log. The engine is told once the game log or the schedule is in, since an older night's backfill has no season totals, which is where a night's own has it told. What fails is tried again for two hours.

### Self-Gating

A look decides here whether work is needed. The post-game decisions are pure functions in `services/facts/gates.py`, each returning a stable reason slug that is logged, stored in `nba.pipeline_batches`, and asserted on in tests.

- **post-game**: one pipeline a look, each once a night, once all games are final (or the window has opened) and, for the ESPN-gated ones, once ESPN's batch has landed; the look at the window's close sweeps the night and says what never ran (`post_game.night`)
- **live-stats**: no gate here. gofer's clock decides when a game is read: it asks which games are coming when it starts and once a day (`GET /v1/internal/live-games/nba`, `services/steps/live_games.py`: the games of `nba.games`, and for a day with none there those of the NBA's schedule file, which has the preseason), reads each every 5 s from half an hour before its own tip, naming the ones it wants (`POST /v1/internal/live-games/nba`), and lets go of a game that an answer calls `stored`. An answer says how each game of the night stands: `ahead`, `on`, `final` (over, and read for `LIVE_STATS_SETTLE_MINUTES` more, since the NBA corrects) or `stored` (`stored_final_games` in `pipelines/live_game_stats.py`: a successful run read it that long after it went final, and no row is still live). A game that is stored isn't read again, one that was moved to another day isn't read today and is waited for at its new start, and once every game of the night is stored the answer's `night` says it is over. Each game's clock, period, status and score come from its live box score; the scoreboard file isn't read (it moves about once in ten minutes). The box scores are read together and a game is written in three statements. A final box score also goes into the game log (`nba.player_game_stats`, under the live run) the moment it is final, and the answer's `night.lines_at` moves on it (gofer sends that to the Night flow, which has the pricing engine price again), so the engine prices the game as played right away: an unchanged re-read writes nothing, and a line the night's box-score batch stored is never written over, the game's or one of its date stored with no game (the rows are locked for the write, and a new line gives way to one written first; the batch stores the NBA's game log over the live lines). Its lines follow the game log's rule on who played: a player the box score marks as played with no time on the clock (on for a dead ball) is in, with `min` 0. The live projection's morning build still waits for that batch: a game whose every line the live run wrote does not count as in (`live_written_games`). Once a game of the day is over, its teams' players read their availability verdicts as the next day will (`known_absences`'s `turned`, in lockstep with the engine), so a verdict the NBA's report already wrote for tomorrow's game counts over tonight's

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
- Auto-creates a `pipeline_run` audit record on start; marks success/failure on completion; a failure is reported to Sentry and is a failed point of `pipeline.run`, which alerts. A readiness check that finds the upstream data not there yet raises `DataNotReady` (`pipelines/base.py`): still a `failed` run, so the next poll retries it, but nothing alerts and it is not sent to Sentry

### Audit Trail

Every pipeline execution writes a record to `nba.pipeline_runs` with:
- Pipeline name, run ID (UUID), status (`running` / `success` / `failed`)
- Start time, end time, duration, records processed
- Error message + traceback on failure

This is what decides whether a pipeline still has to run tonight. The data checks that each pipeline ran read it too: a check's result is a point itself, and a point is never worked out from other points. The dashboard reads each run's point of `pipeline.run` instead, which carries the run's id and its records.

A `running` record whose pipeline's lock nobody holds was cut off (a crash, or a deploy that stopped the old container before it was done), and is closed as `failed` on startup and by each look at a night or a morning (`services/facts/cut_runs.py`), which also sends the point that the run itself couldn't. A deploy leaves the old container up to finish what it is on, so its run stays `running` until it ends. One that Railway stops at the end of that time stays `running` until the next such look, and holds nothing up.

Every batch **decision** writes a record to `nba.pipeline_batches` — which pipelines a look chose to run, which it skipped and why (the reason slugs from `services/facts/gates.py`), and how each turned out once it finished. `pipeline_runs` records the runs that happened; this records the ones that didn't, which is the half that was missing when `daily_matchup_scores` went five days without running and the evidence had to be reconstructed from the shape of the data it failed to write (`docs/PENDING_PROD_CHECKS.md` #3).

Rows are written when a night's look runs a pipeline or holds back all that are left, and once per night when its window closes. Looks with nothing due are not recorded. Every write is best-effort: an unwritable audit table degrades to no record, never to a skipped pipeline.

### Resilience

- **Retries**: `@with_retry(max_attempts=3)` decorator using tenacity with exponential backoff on `RetryableError` subclasses (`RateLimitError`, `NetworkError`, `ServerError`)
- **Circuit breakers**: `nba_api_circuit` and `espn_api_circuit` open after 5 consecutive failures, recover after 60s
- **stats.nba.com 5xx / empty bodies**: `sources/patches.py` re-asks a stats.nba.com request up to 4 times (1 s, 2 s, 4 s apart, and within 20 s in all — a re-ask's timeout is what is left of that) when the answer is a 5xx, empty, or not JSON, then raises `ServerError` / `NetworkError` with the status code so `@with_retry` retries the call. The re-asks sit below `nba_api_circuit`: the circuit counts a call that stayed bad after them, not each flaky response. Each re-ask logs a `stats_reask` warning, so a night of flaky answers that all came good is still visible. 4xx is not retried; cdn.nba.com (live) responses are left alone
- **cdn.nba.com with no answer**: the live scoreboard and box score requests get 4 s to connect and 3 s more to be answered, and one that gets no answer (a timeout, a failed connection or proxy tunnel, a broken HTTP/2 stream) is asked once more on a new connection, with what is left of the caller's timeout (30 s). The proxy's entry nodes go silent now and then: a kept tunnel through one used to hold its request for the whole 30 s and fail the run, and a new connection waited 15 s on a silent first address before trying the next. Each second ask logs a `cdn_reask` warning with what the first one cost. An answer of any status is never asked again
- **HTTP client**: `ResilientHTTPClient` combines retry + circuit breaker with classified error types

### Extractors

Extractors in `sources/` wrap external data sources:

- `NBAApiExtractor` — wraps `nba_api` endpoints (PlayerGameLogs, BoxScoreAdvanced, LeagueLeaders, live BoxScore)
- `ESPNExtractor` — ESPN Fantasy API (ownership percentages, matchup scores, roster data)
- `YahooExtractor` — Yahoo Fantasy API

## Alerting

What goes wrong here reaches the app's owners in two ways, and neither is a sender of our own.

- **What we measure** goes to our own metrics proxy ([moxie](https://github.com/court-vision/moxie)), which keeps it, shows it on the dashboard's Overview and alerts by the rule declared beside each metric. A **critical** alert is a push the moment it opens and another when it is over; a **warning** is a line in the one email of the morning. The proxy keeps its open alerts in the database, so a deploy never sends one again, and a problem that lasts is told once.
- **What can't wait for a point** goes straight to the notification service (`notifier`, in [gofer](https://github.com/court-vision/gofer)) through `services/clients/owners.py`, for each id of `OPS_ALERT_USER_IDS`: what Railway says broke (a push), and that the pricing model tuned itself (an email).

Both need their settings (`METRICS_URL` and `METRICS_TOKEN`, `NOTIFIER_URL` and `NOTIFIER_TOKEN`). Without them, as in a local run, nothing is sent and nothing else changes. The GitHub Actions failure steps post to a Discord webhook of their own, when the `ALERT_WEBHOOK_URL` secret is set.

**Railway's project webhook** posts deploys that failed, crashed or ran out of memory to `POST /v1/webhooks/railway` on the public port, with `Authorization: Bearer <RAILWAY_WEBHOOK_TOKEN>` as a custom header (its own secret, so Railway never holds the token that starts pipelines, and it can be changed alone). Each is one push per service and kind every half hour, so a crash loop isn't a push a restart. Anything else Railway sends, and preview environments, are answered 200 and dropped; when the owners couldn't be told the answer is 503, and Railway tries again. Set up in Railway: project Settings, Webhooks: URL `https://data.courtvision.dev/v1/webhooks/railway`, events Deployment failed, crashed and OOM killed, and the header. Neither the route nor the notification service needs the database to be up. The data platform's own outage is the outside uptime check's to report: a service that is down can't take its own crash event.

### Little checks in the code

A metric or a check is declared at the top of the module it is about, with its rule and what to do about it. Recording one returns at once and never raises, and no code may read one back to decide anything. A point holds ids and fixed words, never a name or what an error said: that is in the logs, under the run's id. Declare a new one in a module that both processes import (`main.py` and `main_public.py`): each says what it measures when it starts, and the proxy goes by the last list; `tests/unit/test_price_checks.py` holds the two to the same.

| Metric | One point of it | An alert after |
|---|---|---|
| `pipeline.run` | A run of a pipeline. One that found its source not there yet (`DataNotReady`) is a normal no, which no rule counts | Critical, one failure. Warning after ten in a row for the four that run all day (`live_game_stats`, `news_feed`, `availability`, `news_claims`), whose job has its own rule, and when 10 of the last 50 runs of one failed |
| `pipeline.whole` | Whether a run that went through got nearly all it went for: not when nothing succeeded, or more than 20 % was lost | Warning, one. Three in a row for `news_feed` and `availability`, 24 for `live_game_stats` |
| `post_game.night` | A night whose post-game window closed: whether every pipeline ran. Once a night, latched on a `window_closed` row in `nba.pipeline_batches` | Critical, one. So a post-game pipeline's own failure is only a warning: the night tries it again after 15 minutes, and this says if none went through |
| `health` | What `GET /health` found of the database and, on the public port, of the private server. When it changes, and otherwise once a minute | Critical, two in a row of one of them |
| `quality.check` | A data check: how many rows were wrong, with the first five of them. See `services/checks/data_quality_service.py` | One: critical for a `critical` check, else a warning. Warning when none ran for 26 hours |
| `lineup_alerts.backend` | A look at the lineups: whether the backend answered for all but two teams | Warning, one |
| `model.finding` | What the newest scored night says of the pricing model, by finding: over four weeks (ten nights or more), lines or minutes that run at least half a point or half a minute high or low, chances to play at least 4 points off, each three times past what luck does, or lines no closer than a plain season average. It is well again once no night of two weeks has had it | Warning, one |
| `espn_id.clash` | Whether every ESPN id went to the player it was matched to. One that another row of `nba.players` holds is left there, and his line is stored without it | Warning, one |
| `board.prices` | A board stored in the morning has enough players (`services/checks/price_checks.py`) | Warning, one |
| `night.prices` | Every team still to play tonight has at least 10 players with a price, and at most 10 of those asked about have none | Warning, two in a row |
| `database.memory`, `database.cpu` | What Postgres's container takes, which the database reads from its own files for us: memory in MB, processor in percent of one core. One of each whenever gofer's clock asks, at `POST /hardware/database`. The first look after a start has no processor, which takes two (`services/checks/database_hardware.py`) | None |

All but the last three rows and `quality.check` are in `services/checks/ops_checks.py`.

**The morning check** is gofer's `data-quality` job (7:00 AM ET). Its warnings go out with the morning's email, a few minutes later.

### Partial success

`PipelineResult` carries `records_processed`, `records_failed`, `records_skipped` and `partial` (a success with failures); the run's message names the failure reasons (`… — 2 of 10 records failed (KeyError=2)`) and `pipeline_partial` is logged at warning. `nba.pipeline_runs` is unchanged — its schema belongs to `backend/migrations`, so the counters live only in the result, the message and the logs. Wired in:

| Pipeline | `increment_failed` | `increment_skipped` |
|---|---|---|
| `daily_matchup_scores` | a team's ESPN/Yahoo fetch or upsert raised | team returned no matchup data |
| `lineup_alerts` | a team's alert processing raised; the backend evaluate call was `unavailable`; an alert email bounced | the backend answered `noop` (nothing actionable) or `skipped` (e.g. `can_write:no_credentials`, `date_mismatch`) |
| `playoff_bracket` | a series upsert raised | — |
| `game_start_times` | a game with an unparseable `gameDateTimeEst`; the CDN → static-file fallback counts as one failed fetch | preseason / placeholder / non-NBA games |
| `live_game_stats` | a tipped-off game with no live box score | games not started yet |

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
| `nba.model_versions` | ModelRefitPipeline, ModelTrialPipeline (the trial); `services/facts/model_versions.py` writes when one was adopted and dropped |
| `nba.night_prices` | No pipeline: `POST /v1/internal/night-prices` (`services/facts/night_prices.py`), which gofer calls after the pricing engine has priced again |
| `nba.player_history` | SeasonHistoryPipeline |
| `nba.injury_reports`, `nba.injury_report_lines` | InjuryReportHistoryPipeline |
| `nba.projection_adjustments` | The projections editor (`api/v1/projections.py`) and `scripts/seed_projection_adjustments.py`; append-only. Two scopes: `preseason` adjustments, read by `cv-projection`, and `season` notes, read by `live-projection` (which parts of one still hold is the pricing engine's to say: `POST /v1/notes/standing`). A third scope, `analyst`, is the analyst pipeline's own notes: live, `live-projection` reads them under the `season` notes; in shadow they are read only by its second projection |
| `nba.team_stats` | TeamStatsPipeline |
| `nba.games` | GameSchedulePipeline, GameStartTimesPipeline |
| `nba.live_player_stats` | LiveGameStatsPipeline |
| `nba.game_plays`, `nba.game_play_feeds` | `POST /v1/internal/live-plays` while a game is on (`services/facts/game_plays.py`), then GamePlaysPipeline once the night is over |
| `nba.player_injuries` | AvailabilityPipeline, as a copy of each date's verdicts for the table's readers (`write_injuries_compat`). ESPNInjuryStatusPipeline, which wrote it once a game day, was retired 2026-12 |
| `nba.breakout_candidates` | Nothing since 2026-12 (BreakoutDetectionPipeline retired; the stored picks are kept) |
| `nba.pipeline_runs` | All pipelines (audit) |
| `nba.pipeline_batches` | The Night flow and `/post-game` by hand (batch decisions) |
| `league.daily_matchup_scores` | DailyMatchupScoresPipeline |
| `nfl.players`, `nfl.games`, `nfl.week_reports` | NflWeekPipeline (ESPN's word) and NflStatsPipeline (nflverse's); `services/facts/nfl_store.py` says which column is whose |
| `nfl.player_weeks` | NflStatsPipeline |
| `mlb.players`, `mlb.games`, `mlb.starters`, `mlb.player_games`, `mlb.projections` | MlbFactsPipeline |

## Adding a New Pipeline

1. Create `pipelines/my_pipeline.py` extending `BasePipeline` with a `config` class attribute
2. Implement `execute(self, ctx: PipelineContext) -> None`
3. Register it in `pipelines/__init__.py` — add an import and an entry in `PIPELINE_REGISTRY`
4. Add a trigger endpoint in `api/v1/pipelines.py` and name its last path segment in the config as `trigger_slug` — the dashboard's Run button posts there. A `SCHEDULED` pipeline names the job its runs are reported as in `cron_job`; the other categories inherit their batch job (`CATEGORY_CRON_JOBS`). `tests/api/test_pipeline_registry_metadata.py` fails a registered pipeline that skips this
5. Add the table: a migration in the backend, and its model in `db/models/nba/`, or in cv-core when the
   backend reads the table too (the cv-core README has the steps)

## Production Deployment

Deployed on Railway. The container runs `entrypoint.sh`, which starts:

- **Private server** (`::8001`, IPv6) — reachable only on Railway's internal network by gofer and backend
- **Public server** (`0.0.0.0:$PORT`) — routed from `data.courtvision.dev`; serves the dashboard only

When either stops by itself, the script stops the other, and Railway starts the container again.

A deploy may go in at any hour, games included. Railway's settings for the service make that so: the health check `/ping` (a build whose two servers don't both start never replaces the one that serves; it doesn't fail with the database, since Railway goes on asking and would restart the container) and 120 seconds to drain (the old container finishes the pipelines and requests it is on; a night's pipelines take at most about 35 each, a read of the news about 95). A run that is cut off all the same, a long model refit say, is closed and run again (`services/facts/cut_runs.py`).

Environment variables are set as Railway service variables. `DATABASE_URL` uses Railway's private PostgreSQL URL.

Deploys go through `railway up` (a tarball upload), which does **not** set `RAILWAY_GIT_COMMIT_SHA` in the container. Both deploy jobs in `.github/workflows/deploy.yml` therefore run `railway variable set "APP_VERSION=${GITHUB_SHA::7}" --service <service> --skip-deploys` right before `railway up` (warn-only, so a CLI hiccup never blocks a deploy); `APP_VERSION` is what `/health`, the logs and Sentry's `release` report. Without it the version reads `dev`.
