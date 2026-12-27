"""
Centralized Settings Configuration

Uses Pydantic Settings to load configuration from environment variables
with validation and type coercion.
"""

from typing import Optional
from urllib.parse import urlsplit
from pydantic import SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from cv_core import crypto, season
from cv_core.season import espn_year_for, season_key, validate_season


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    # Database
    database_url: str
    # How long a pooled connection lives, counted from when it was *opened*:
    # Peewee compares that age at check-out and at check-in, so a connection
    # is dropped once it is this old even if it was busy the whole time. This
    # used to be 300 s. Every connection then died five minutes after it was
    # opened, and Peewee opens new ones one at a time under the pool lock, so
    # the first burst after that queued one TCP+TLS+SCRAM handshake per
    # connection (14-28 ms each in prod). Production Postgres has no
    # idle_session_timeout and keeps idle sessions for days, so an idle hour
    # is safe. The trade: after a Postgres restart each pooled connection
    # fails one query before the pool discards it (it never re-uses one in an
    # unknown state, and core.middleware evicts the request's), where at 300 s
    # any connection opened more than five minutes earlier was dropped untried.
    db_pool_stale_timeout_seconds: int = 3600

    # Season. Both default to the current season derived from today's date
    # (flips on Aug 1); set NBA_SEASON / ESPN_YEAR to pin them.
    nba_season: str = ""
    espn_year: int = 0

    # ESPN Configuration
    espn_league_id: int = 993431466

    # Residential proxy for stats.nba.com (cloud IPs are often blocked)
    # Format: http://username:password@host:port
    nba_api_proxy_url: Optional[str] = None

    # ESPN's league-wide injury list (site.api.espn.com) goes through the same proxy when
    # one is set: since 2026-12-02 17:50Z ESPN has answered this service's cloud egress
    # with 403 on every poll, while the list loads fine from elsewhere. False = direct.
    espn_injuries_via_proxy: bool = True

    # ESPN's per-player news (the news feed's `espn_player_news`, same host) has had
    # the same 403 since then, so it takes the same proxy. It is the proxy's biggest
    # ESPN reader: about 7 KB gzipped a read, a third of the 200-player watch set
    # every 5 minutes, so about 4 GB a month (news_watch_slices = 6 halves it).
    # False = direct.
    espn_player_news_via_proxy: bool = True

    # The NBA's official injury report (ak-static.cms.nba.com, one PDF each quarter
    # hour; pipelines/extractors/nba_injury_report.py) loads from a cloud host as it
    # is, so it goes direct. True sends it through the proxy above, should the host
    # ever turn this service's egress away: about 90 KB a report, 96 a day.
    nba_report_via_proxy: bool = False

    # The availability pipeline reads that report (source `nba_report`). False stops
    # reading it and takes what it already said out of every verdict: its stored lines
    # stay in the log, a verdict it decided is resolved again from ESPN's two feeds and
    # the box score, and one that only the report spoke for stays until its date passes.
    availability_reads_nba_report: bool = True

    # cdn.nba.com (the live scoreboard and box scores) over kept connections
    # rather than a new one per file (utils/patches.py). False is the old
    # behaviour, should the proxy or the CDN ever mishandle a reused connection.
    nba_cdn_keep_connections: bool = True

    # Resilience
    retry_max_attempts: int = 3
    retry_base_delay: float = 2.0
    retry_max_delay: float = 30.0
    circuit_breaker_threshold: int = 5
    circuit_breaker_timeout: int = 60
    http_timeout: int = 30

    # Logging
    log_level: str = "INFO"
    log_format: str = "json"  # "json" or "console"
    service_name: str = "court-vision-data-platform"

    # Pipeline Auth
    pipeline_api_token: SecretStr

    # GitHub repository_dispatch for nightly production deploys
    # Token requires repo + workflow scopes. Repos are the GitHub repos for each service.
    github_deploy_token: Optional[SecretStr] = None
    backend_github_repo: Optional[str] = None        # e.g. "username/backend"
    data_platform_github_repo: Optional[str] = None  # e.g. "username/data-platform"

    # Resend (email notifications)
    resend_api_key: Optional[SecretStr] = None
    notification_from_email: str = "alerts@courtvision.dev"
    lineup_alert_window_minutes: int = 150  # broad outer gate; must be >= max user-configurable value (150)

    # Web push (push alerts, phone screens step 2b): the VAPID private key, the 32-byte P-256
    # scalar in base64url (cv_core.web_push.generate_vapid_keys). Unset, alerts only email.
    # The browser's public key is derived from it, so it is the one value to set, the same on
    # the backend and the data platform. The subject tells push services who sends.
    vapid_private_key: Optional[SecretStr] = None
    vapid_subject: str = "https://www.courtvision.dev"

    # Backend internal API. The lineup-alerts pipeline asks the backend for each
    # opted-in team's fill plan (POST /v1/internal/jobs/lineup/evaluate; the
    # backend owns the ESPN roster read, eligibility, locks and the planner, and
    # applies the plan for auto-lineup users). Authenticated with the same
    # PIPELINE_API_TOKEN both services share. Unset -> the pipeline logs
    # `backend_not_configured` and does nothing for any team.
    # Railway private networking only (validator below):
    #   production: http://backend.railway.internal:8080  (service `api`, private domain `backend`)
    #   staging:    http://api-staging.railway.internal:8080
    backend_internal_url: Optional[str] = None
    # The features service (the Rust valuation the standard boards and the projections
    # editor's ranks are asked of first, services/valuation_client.py; "Facts in Python,
    # processing in Rust" step 3a). Both set, or the backend answers as before. The token
    # is the one the backend and gofer send it (FEATURES_TOKEN). Railway private
    # networking only (validator below): production http://features.railway.internal:8080.
    features_server_endpoint: Optional[str] = None
    features_token: Optional[SecretStr] = None
    # Restate's ingress, where a change made by hand (a forced post-game run, a backfill, the
    # dashboard's "Reprice now") tells the durable flows to have the engine price again
    # (services/flows_client.py; Backboard row restate-flows). Unset, nothing is told. Railway
    # private networking only (validator below): production http://restate.railway.internal:8080.
    restate_ingress_url: Optional[str] = None
    # Our own metrics (the repo moxie; services/price_checks.py is the first to record any): where the
    # metrics proxy is, over private networking on Railway, and the token it takes. Without both,
    # nothing is kept or sent, and nothing else changes.
    metrics_url: Optional[str] = None
    metrics_token: Optional[SecretStr] = None
    # The live rankings' analyst (pipelines/analyst.py): at most this many reads a
    # run, the strongest reasons first. Each is one model call on the backend,
    # which holds the switch (ANALYST_ENABLED, with AI_ENABLED) and the month's budget;
    # 0 here asks for none and still builds the shadow projection and boards.
    analyst_max_reads: int = 20
    # Whether the analyst's notes reach the projection and boards everybody sees
    # (the Live rankings plan, step 5; on from 2026-11-26 at the owner's word, ahead of
    # the three scored weeks its gate asked for). false puts it back in shadow from the
    # next run: its notes then move only a second projection and second boards.
    analyst_live: bool = True
    # Read timeout per evaluate call: > backend roster read + 30 s writer call + re-read.
    backend_timeout_seconds: float = 45.0
    # Daily actions at Act (POST /v1/internal/jobs/daily-actions/run): board and
    # free-agent reads and writes, each verified, so its read timeout is its own.
    # (The name is the scheduled-pickups tick's, which went to gofer at the
    # trigger runner's step 3.)
    pickups_backend_timeout_seconds: float = 120.0

    # Pre-game pipeline scheduling
    pre_game_window_minutes: int = 150  # how many minutes before first tip-off pre-game pipelines become eligible

    # Post-game pipeline scheduling
    estimated_game_duration_minutes: int = 150  # time added to latest game start to estimate end (~2.5hr)
    post_game_pipeline_window_minutes: int = 210  # window after estimated end to attempt trigger
    # Retry budget per night for ESPN-gated pipelines. The gate used to return
    # "run" on every ESPN error, so an outage meant a failing run every 15
    # minutes for the whole window; this bounds it. See pipelines/gates.py.
    # 6 rather than 3 since the write-side pairing guard landed: a run that
    # skips because ESPN's period advanced ahead of its totals still counts
    # against this budget, so the budget is also the tolerance for that lag
    # (6 x 15 min polls = ~90 minutes of period-before-totals slack).
    espn_gate_max_attempts: int = 6

    # Live stats: how long after a game goes final (by its box score or the
    # scoreboard, whichever says so first) the live-stats pipeline keeps
    # re-reading its box score. After that, once one successful run has stored
    # the box score, the game is settled and later polls skip it
    # (pipelines/live_game_stats.py, stored_final_games). The margin covers a
    # stat corrected after the buzzer; a final taken back by a review starts
    # it again.
    live_stats_settle_minutes: int = 15

    # Live stats: how many box scores one run reads at a time. A night's games
    # were read one after another (0.3-0.9 s each, so about 8 s for 8 games);
    # together they take about as long as the slowest. 1 reads them in turn
    # again, in the pipeline's own thread.
    live_box_score_workers: int = 8

    # A game's plays (cdn.nba.com, pipelines/extractors/nba_plays.py) are read directly: the
    # backend has read the box scores beside them that way all along. True sends them through
    # the proxy above, should the CDN ever turn this service's egress away. That costs money:
    # 34 KB a game each time its file changes, every few seconds while it is on.
    live_plays_via_proxy: bool = False
    # How many games' plays are read at a time, on threads of their own, and how long one read may take.
    live_plays_workers: int = 8
    live_plays_timeout_seconds: float = 8.0

    # The availability pipeline copies each date's verdicts into nba.player_injuries
    # for that table's readers (Scout's status chip, team rosters, the AI tool), which
    # gives off days and the offseason a status (docs/NEWS_AND_INJURY_PIPELINES_PLAN.md
    # § 1). It is that table's only writer since the PRE_GAME espn_injury_status
    # pipeline was retired (2026-12, the plan's decision 9), so off leaves the table
    # as it stands, and the Freshness page reports it stale after the next first tip.
    availability_writes_injuries: bool = True

    # The news feed (pipelines/news_feed.py; the plan's § 3), every 5 minutes. ESPN's
    # per-player news has no league-wide feed, so it is read for a watch set: the
    # players on every Court Vision league's latest lineup snapshot plus the
    # `news_free_agents` most-rostered others, at most `news_watch_max`, a
    # `news_watch_slices`-th of it per tick (so each player every 15 minutes).
    news_free_agents: int = 50
    news_watch_max: int = 200
    news_watch_slices: int = 3
    news_player_items: int = 5
    # Seconds a tick may spend on those per-player reads (the run's timeout is 240)
    news_player_read_budget_seconds: int = 90
    # RealGM's Wiretap moves hourly: read it on one tick in this many
    news_realgm_every: int = 3

    # OpenRouter (https://openrouter.ai/settings/keys): the key the news-claims reader
    # asks Jev with. Unset -> the reader never runs and nothing is spent.
    openrouter_api_key: Optional[SecretStr] = None

    # The news-claims reader (pipelines/news_claims.py): after each news tick it asks a
    # decision model what the new injury, availability and lineup items say about each
    # player's next game, and stores the answers in nba.news_claims. It spends money:
    # each request is billed for its input (about 800 tokens, at $0.042 a million on
    # 2026-12-06). false stops the requests with the key still in place.
    news_claims_enabled: bool = True
    # An answer it is sure of is a claim, written to the report log as a `news_claim`,
    # where it moves the player's verdict until the NBA's report speaks (live since
    # 2026-12-11). False puts the reader back in shadow: it asks and stores as before
    # and writes no claim to the log, and the availability job's next tick takes the
    # claims already there out of the verdicts, today's and those of the days ahead
    # (one a claim decided is resolved again from the other sources, or is available
    # again when no other source names him). True again, a claim in the log counts
    # the next time its player's verdict is resolved.
    news_claims_live: bool = True
    # Pinned, not `~typesafe/jev-latest`: thresholds drawn on one release do not carry to the next.
    news_claims_model: str = "typesafe/jev-1.14"
    # At most this many requests a run (one per item and player, every 5 minutes)
    news_claims_max_per_run: int = 40
    # How far back an unread item is still read: what a first run, or one after an outage, catches up on
    news_claims_lookback_hours: int = 12
    # Nothing more is asked once a calendar month's (UTC) requests have cost this many dollars
    news_claims_monthly_cap_usd: float = 2.0

    # Development mode
    development_mode: bool = False

    # Deployment metadata (Railway injects these at runtime; unset locally).
    # Deploys go through `railway up` (a tarball upload), which does NOT set
    # RAILWAY_GIT_COMMIT_SHA; the deploy workflow sets APP_VERSION on the service
    # right before `railway up` instead. Version resolution: APP_VERSION, then
    # RAILWAY_GIT_COMMIT_SHA[:7], then "dev".
    app_version: Optional[str] = None
    railway_git_commit_sha: Optional[str] = None
    railway_environment_name: Optional[str] = None
    railway_service_name: Optional[str] = None

    # Sentry. No DSN -> SDK not initialised (dev, tests).
    sentry_dsn: Optional[SecretStr] = None
    sentry_environment: Optional[str] = None  # defaults to the Railway environment name, else "development"
    sentry_traces_sample_rate: float = 0.0

    # Ops alerts go to the app's owners and/or a Discord (or Slack) incoming
    # webhook. Neither set -> services.alert_service is a no-op (set on
    # production only).
    # OPS_ALERT_USER_IDS: usr.users ids, comma-separated ("11" or "11,12"). Each
    # gets critical alerts and their "recovered" notes as a push on every device
    # they turned push on for (email when no device takes it), and warnings by
    # email.
    ops_alert_user_ids: str = ""
    # RAILWAY_WEBHOOK_TOKEN: the bearer token Railway's project webhook sends to
    # POST /v1/webhooks/railway, and the only token that route takes. Its own
    # secret, so the webhook never holds the pipeline token. Unset -> 503.
    railway_webhook_token: Optional[SecretStr] = None
    alert_webhook_url: Optional[SecretStr] = None
    alert_webhook_format: str = "discord"  # "discord" (embeds) or "slack" ({"text": ...})
    alerts_enabled: bool = True
    # cron_failure_streak fires when a cron job's consecutive failures reach its
    # threshold (JSON in the env var; unknown jobs use the default).
    alert_cron_streak_thresholds: dict[str, int] = {
        "live-stats": 9,          # five-second cadence while games are on: nine misses is 45 s, as three were at 15 s
        # The durable flows' looks (one run a look): one that isn't answered is tried again after 30 s,
        # then a minute, two, four and every five, so three in a row is a minute and a half.
        "post-game": 3,
        "daily-rankings": 3,
        "engine-rerun": 3,
        "day-turn": 3,
        "data-quality": 3,
        "preseason-market": 3,
        "playoffs": 3,
        "pre-game": 3,
        "news": 3,
        "news-claims": 3,
        "player-profiles": 3,
        "schedule-sync": 3,
        "late-scratch": 3,
        "deploy": 1,
        "scheduled-pickups": 5,   # one run per attempt at a pickup; a failed one is tried again within minutes
        "availability": 3,        # two-minute cadence: three misses is six minutes
        "dime-checkins": 3,       # runs when a check-in falls due; a failed run's are retried a minute later
        "stream-lanes": 5,        # one run per decision; a failed one is tried again within minutes
        "dime-asks": 5,           # one run per ask; a failed one is tried again within minutes
        "live-plays": 18,         # beside live-stats, on its beat: a minute and a half or more without a play read, not a slow file
        "night-prices": 10,       # after each rerun of the engine; a miss costs the Model page one bar
    }
    alert_cron_streak_default_threshold: int = 2

    # The private uvicorn process (main.py) as seen from the public one (main_public.py).
    # uvicorn binds `::` IPv6-only (asyncio sets IPV6_V6ONLY), hence the [::1] loopback.
    private_port: int = 8001
    private_health_url: Optional[str] = None  # derived from private_port when unset

    # Envelope-encryption keys for stored provider credentials, as
    # "1:<fernet-key>,2:<fernet-key>" (newest last). Must match the backend's
    # value -- both services decrypt the same rows. Empty disables the store and
    # falls back to the legacy plaintext column. See cv_core/crypto.py.
    credential_keys: str = ""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, v: str) -> str:
        """Validate log level is a valid Python logging level."""
        valid_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        upper_v = v.upper()
        if upper_v not in valid_levels:
            raise ValueError(f"log_level must be one of {valid_levels}")
        return upper_v

    @field_validator("log_format")
    @classmethod
    def validate_log_format(cls, v: str) -> str:
        """Validate log format is either json or console."""
        lower_v = v.lower()
        if lower_v not in {"json", "console"}:
            raise ValueError("log_format must be 'json' or 'console'")
        return lower_v

    @field_validator("alert_webhook_format")
    @classmethod
    def validate_alert_webhook_format(cls, v: str) -> str:
        lower_v = v.lower()
        if lower_v not in {"discord", "slack"}:
            raise ValueError("alert_webhook_format must be 'discord' or 'slack'")
        return lower_v

    @model_validator(mode="after")
    def require_private_backend_on_railway(self) -> "Settings":
        """A deployed data-platform must reach the backend over Railway private networking only.

        Mirrors the backend's `require_private_sqlmate_on_railway`: the pipeline
        token travels in this call, so it never leaves the private network.
        """
        if not self.railway_environment_name or not self.backend_internal_url:
            return self

        parsed = urlsplit(self.backend_internal_url)
        hostname = parsed.hostname or ""
        if parsed.scheme != "http" or not hostname.endswith(".railway.internal"):
            raise ValueError(
                "BACKEND_INTERNAL_URL must use an http://*.railway.internal private domain on Railway"
            )
        return self

    @model_validator(mode="after")
    def require_private_features_on_railway(self) -> "Settings":
        """The features token travels with every board request: on Railway it stays on the private network."""
        if not self.railway_environment_name or not self.features_server_endpoint:
            return self
        parsed = urlsplit(self.features_server_endpoint)
        hostname = parsed.hostname or ""
        if parsed.scheme != "http" or not hostname.endswith(".railway.internal"):
            raise ValueError(
                "FEATURES_SERVER_ENDPOINT must use an http://*.railway.internal private domain on Railway"
            )
        return self

    @model_validator(mode="after")
    def require_private_restate_on_railway(self) -> "Settings":
        """Restate's ingress is open to the private network and to nothing else: a command goes there on it."""
        if not self.railway_environment_name or not self.restate_ingress_url:
            return self
        parsed = urlsplit(self.restate_ingress_url)
        hostname = parsed.hostname or ""
        if parsed.scheme != "http" or not hostname.endswith(".railway.internal"):
            raise ValueError(
                "RESTATE_INGRESS_URL must use an http://*.railway.internal private domain on Railway"
            )
        return self

    @model_validator(mode="after")
    def derive_season(self) -> "Settings":
        """NBA_SEASON defaults to today's season; ESPN_YEAR to the season's end year."""
        if not self.nba_season:
            self.nba_season = season_key()
        validate_season(self.nba_season)
        if not self.espn_year:
            self.espn_year = espn_year_for(self.nba_season)
        return self

    @model_validator(mode="after")
    def derive_sentry_environment(self) -> "Settings":
        if not self.sentry_environment:
            self.sentry_environment = self.environment
        if not self.private_health_url:
            self.private_health_url = f"http://[::1]:{self.private_port}/health"
        return self

    @property
    def environment(self) -> str:
        """Deployment environment name: Railway's, else "development"."""
        return self.railway_environment_name or "development"

    @property
    def release(self) -> Optional[str]:
        """The deployed build's identifier (APP_VERSION, else the Railway commit SHA); None locally."""
        return (self.app_version or "").strip() or (self.railway_git_commit_sha or "").strip() or None

    @property
    def version(self) -> str:
        """Short build identifier for /health, logs and alert footers ("dev" outside a deploy)."""
        return (self.release or "")[:7] or "dev"


def get_settings() -> Settings:
    """
    Get application settings.

    This function creates a new Settings instance each time,
    allowing for testing with different configurations.
    For production use, consider caching with functools.lru_cache.
    """
    return Settings()


# Default settings instance for convenience
# Import this for quick access: from core.settings import settings
settings = Settings()

# What cv-core asks a service for: its keyring and its season. Read from the
# settings each time, so a local `.env` and a test's own values count.
crypto.set_keys_source(lambda: settings.credential_keys)
season.set_season_source(lambda: settings.nba_season)
