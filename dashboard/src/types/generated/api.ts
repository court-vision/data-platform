// Generated from this repo's own API by typestry (python -m gen types). Do not edit.

/** The contract of the Court Vision Data Platform. Pipeline monitoring dashboard */

/** a game in the NBA's numbering (nba.games.game_id) */
export type NbaGameId = string & { readonly __is?: "NbaGameId" };

/** a player in ESPN's numbering, not the NBA's */
export type EspnPlayerId = number & { readonly __is?: "EspnPlayerId" };

/** a player in the NBA's numbering (nba.players.id) */
export type NbaPlayerId = number & { readonly __is?: "NbaPlayerId" };

export type AiLine =
  | "desk"
  | "autopilot"
  | "analyst";

export type AiFeature =
  | "chat"
  | "draft"
  | "checkin_reply"
  | "checkin"
  | "analyst"
  | "unlinked";

export type AiBillState =
  | "ok"
  | "no_key"
  | "refused"
  | "unavailable"
  | "unreachable";

export type AiCapLine =
  | "desk"
  | "autopilot"
  | "analyst"
  | "app";

/** Standard API response statuses */
export type ApiStatus =
  | "success"
  | "error"
  | "skipped"
  | "bad_request"
  | "validation_error"
  | "authentication_error"
  | "authorization_error"
  | "not_found"
  | "conflict"
  | "rate_limited"
  | "server_error";

/** Status of a pipeline job. */
export type JobStatus =
  | "pending"
  | "running"
  | "completed"
  | "failed";

/** Response for GET /v1/dashboard/ai-spend. */
export interface AiSpendResponse {
  data: AiSpendReport;
  message: string;
  status: string;
}

export interface AiSpendReport {
  app: AiSpendApp;
  as_of: string;
  days: number;
  lines: AiSpendLine[];
  month_start: string;
  read_max_micros: number;
  rows: AiSpendRow[];
  since: string;
  teams: AiSpendTeam[];
  turn_max_micros: number;
  usage: AiUsageRow[];
  users: AiSpendUser[];
}

/** The whole app's month so far against its cap: every line together. */
export interface AiSpendApp {
  cap_micros: number | null;
  cap_set: boolean;
  default_cap_micros: number | null;
  open_micros: number;
  spent_micros: number;
  updated_at: string | null;
  updated_by: string | null;
}

/** One line's month so far. */
export interface AiSpendLine {
  cap_micros: number | null;
  cap_set: boolean;
  default_cap_micros: number | null;
  line: AiLine;
  open_micros: number;
  spent_micros: number;
  updated_at: string | null;
  updated_by: string | null;
}

/** The ledger over the window, summed per UTC day, line, feature, user and team. */
export interface AiSpendRow {
  cost_micros: number;
  day: string;
  detail: string | null;
  entries: number;
  feature: AiFeature;
  line: AiLine;
  open_micros: number;
  team_id: number | null;
  user_id: number | null;
}

export interface AiSpendTeam {
  name: string;
  team_id: number;
  user_id: number;
}

/**
 * What each call's own record says it used, per UTC day, feature and model: the AI desk's turns and
 * the analyst's reads. Spend whose record is gone (a deleted chat) or never written (an open
 * reservation) is in the ledger only.
 */
export interface AiUsageRow {
  cache_creation_input_tokens: number;
  cache_read_input_tokens: number;
  cost_micros: number;
  day: string;
  feature: AiFeature;
  input_tokens: number;
  model: string;
  model_calls: number;
  output_tokens: number;
  records: number;
}

/** A user on the AI desk's allowlist, or with spend or a cap: their month on each line. */
export interface AiSpendUser {
  allowed: boolean;
  autopilot: AiUserLine;
  desk: AiUserLine;
  email: string;
  user_id: number;
}

export interface AiUserLine {
  cap_micros: number | null;
  cap_set: boolean;
  default_cap_micros: number | null;
  spent_micros: number;
  updated_at: string | null;
  updated_by: string | null;
}

/** Response for GET /v1/dashboard/ai-spend/bill. */
export interface AiBillResponse {
  data: AiBill;
  message: string;
  status: string;
}

export interface AiBill {
  days: AiBillDay[];
  keys: AiBillKey[];
  message: string | null;
  months: AiBillMonth[];
  read_at: string;
  refreshed_at: string | null;
  state: AiBillState;
}

export interface AiBillDay {
  billed_micros: number;
  day: string;
  ledger_micros: number;
  open_micros: number;
  ours_micros: number | null;
}

/** An API key Anthropic billed this month, as its key list names it. */
export interface AiBillKey {
  api_key_id: string | null;
  billed_micros: number;
  hint: string | null;
  name: string | null;
  ours: boolean;
}

/** One calendar month (UTC): what Anthropic bills against what the ledger priced. */
export interface AiBillMonth {
  billed_micros: number;
  ledger_micros: number;
  month: string;
  open_micros: number;
  ours_micros: number | null;
}

/**
 * Set a line's monthly cap (no `user_id`), the whole app's (`line` app), or one user's on the desk or
 * autopilot line. `monthly_usd` null clears it: the backend's default applies again.
 */
export interface AiCapRequest {
  author?: string | null;
  line: AiCapLine;
  monthly_usd?: number | string | null;
  user_id?: number | null;
}

/** Response for PUT /v1/dashboard/ai-spend/caps. */
export interface AiCapResponse {
  data: AiCapData;
  message: string;
  status: string;
}

export interface AiCapData {
  cap_micros: number | null;
  cap_set: boolean;
  default_cap_micros: number | null;
  line: AiCapLine;
  updated_at: string | null;
  updated_by: string | null;
  user_id: number | null;
}

/** Response for GET /v1/dashboard/availability. */
export interface AvailabilityResponse {
  data: AvailabilityScorecard;
  message: string;
  status: string;
}

export interface AvailabilityScorecard {
  /** False until the pipeline has written a report in the window */
  available: boolean;
  /** Newest date first, then by tip */
  calls: AvailabilityCall[];
  /** Newest first */
  dates: AvailabilityDay[];
  days: number;
  /** (RFC 3339) */
  generated_at: string;
  /** (YYYY-MM-DD) */
  since: string;
  summary: AvailabilitySummary;
  /** (YYYY-MM-DD) */
  until: string;
}

/** One player on one game date, as the scorecard judges him. */
export interface AvailabilityCall {
  detail: string | null;
  /** When our ESPN fantasy poll saw his status go out and stay out to the tip (RFC 3339) */
  espn_at: string | null;
  /** ESPN fantasy's status at the tip */
  espn_at_tip: string | null;
  /** (YYYY-MM-DD) */
  game_date: string;
  game_id: string | null;
  /** espn_at minus ours_at; positive when we were first */
  lead_minutes: number | null;
  name: string;
  /** When our verdict, ESPN fantasy left out, went out and stayed out to the tip (RFC 3339) */
  ours_at: string | null;
  /** The source that decided that out */
  ours_by: string | null;
  outcome: "us_first" | "same_poll" | "espn_first" | "us_only" | "espn_only" | "carried" | "unannounced" | "false_out" | "pending";
  /** Whether he played the game (a line in nba.player_game_stats); None until its stats are in */
  played: boolean | null;
  player_id: number;
  reason: string | null;
  team: string | null;
  /** (RFC 3339) */
  tip: string;
  /**
   * The full verdict at the tip, ESPN fantasy's floor included, replayed from the report log with the
   * current resolver (not read from nba.player_availability)
   */
  verdict_at_tip: string | null;
  verdict_by: string | null;
}

export interface AvailabilityDay {
  calls: number;
  /** Both ESPN sources were first read before the first tip; only covered dates are scored */
  covered: boolean;
  /** The pipeline's first report for the date (RFC 3339) */
  first_poll: string | null;
  /** (RFC 3339) */
  first_tip: string | null;
  /** (YYYY-MM-DD) */
  game_date: string;
  games: number;
}

export interface AvailabilitySummary {
  carried: number;
  /** Players who played whom ESPN fantasy itself had out at the tip */
  espn_false_outs: number;
  espn_first: number;
  espn_only: number;
  /** Out at the tip, and he played */
  false_outs: number;
  /** False outs that only ESPN fantasy's floor made out */
  false_outs_floor: number;
  /** The source behind each us_first and us_only */
  first_by: { [key: string]: number };
  /** (us_first + us_only) / races; None with no races */
  first_share: number | null;
  /** races > 0, first_share > 0.5, and no false out beyond the floor's */
  gate_met: boolean;
  /** Over the races both sides called; positive when we were first */
  median_lead_minutes: number | null;
  pending: number;
  /** Scratches at least one side called out by the tip, carried ones aside */
  races: number;
  same_poll: number;
  unannounced: number;
  us_first: number;
  us_only: number;
}

/** Response for GET /v1/dashboard/availability/news-claims. */
export interface NewsClaimsResponse {
  data: NewsClaimsScorecard;
  message: string;
  status: string;
}

export interface NewsClaimsScorecard {
  /** False until the reader has stored an answer in the window */
  available: boolean;
  /** Newest reading first; at most `calls_limit` */
  calls: NewsClaimCall[];
  calls_limit: number;
  days: number;
  /** (RFC 3339) */
  generated_at: string;
  /** (YYYY-MM-DD) */
  since: string;
  summary: NewsClaimsSummary;
  /** (YYYY-MM-DD) */
  until: string;
}

/** One stored reading, as the scorecard judges it. */
export interface NewsClaimCall {
  agreement: "same" | "differ" | "jev_only" | "resolver_only" | "neither";
  /** The model's probability for that status */
  chance: number | null;
  /** The status, when both of the reader's floors are met: what a verdict would take */
  claim: string | null;
  /** (YYYY-MM-DD) */
  game_date: string;
  game_id: string;
  /** The claim against the result; None with no claim */
  grade: "right" | "wrong" | "open" | "pending" | null;
  headline: string;
  /**
   * report_at minus when we stored the news item (not read_at: a backlog can store the answer later),
   * in minutes, unrounded; positive when the news said it before the report. None without a report_at
   */
  lead_minutes: number | null;
  name: string;
  news_item_id: number;
  /** Whether he played the game (a line in nba.player_game_stats); None until its stats are in */
  played: boolean | null;
  player_id: number;
  /** When the model's answer was stored (RFC 3339) */
  read_at: string;
  /**
   * When we first read the NBA's injury report giving him the claim's word for this game, before its
   * tip. None when we stored the item after the tip, or the game has no start time yet (RFC 3339)
   */
  report_at: string | null;
  /** What our own text reader (the resolver's regular expressions) read from the same words */
  resolver: string | null;
  /** Our reader's status against the result; None when it read none */
  resolver_grade: "right" | "wrong" | "open" | "pending" | null;
  /** The news item's source: espn_injuries, rotowire_rss, ... */
  source: string;
  /** The model's probability that the text gives the game a status; None = refused */
  states_status: number | null;
  /** The status the model picked, however sure it was */
  status: string | null;
  team: string | null;
  /** (RFC 3339) */
  tip: string | null;
  url: string | null;
  /** When the item said it: its published time, else when we fetched it (RFC 3339) */
  written_at: string;
}

export interface NewsClaimsSummary {
  /** One row per way the two readers can stand */
  agreements: NewsClaimAgreementRow[];
  /** Readings the model gave a status, both floors met */
  claims: number;
  /** What the window's requests cost */
  cost_usd: number;
  /** Ascending by states_min */
  floors: NewsClaimFloor[];
  input_tokens: number;
  jev: NewsClaimTally;
  /**
   * Whether a claim is written to the report log, where it moves the player's verdict
   * (NEWS_CLAIMS_LIVE). False: the reader is in shadow
   */
  live: boolean;
  /** Over the matched claims; positive when the news came first */
  median_lead_minutes: number | null;
  month_cap_usd: number;
  /** This calendar month's requests (UTC) */
  month_spent_usd: number;
  /** Matched claims stored before the report said so */
  news_first: number;
  /** Answered, and below a floor */
  no_claim: number;
  readings: number;
  /** The model refused the questions */
  refused: number;
  /** Claims about a game date the NBA report was read for */
  report_covered: number;
  /** Matched claims stored after it did */
  report_first: number;
  /** Of those, claims the report gave the same word at some point */
  report_matched: number;
  resolver: NewsClaimTally;
  /** Most readings first */
  sources: NewsClaimSource[];
  /** The reader's floor for states_status */
  states_min: number;
  /** The reader's floor for the status's own probability */
  status_min: number;
  /** The five words, in the report's order */
  words: NewsClaimWord[];
}

/** The readings where the two readers stood one way to each other. */
export interface NewsClaimAgreementRow {
  agreement: "same" | "differ" | "jev_only" | "resolver_only" | "neither";
  jev: NewsClaimTally;
  readings: number;
  resolver: NewsClaimTally;
}

/** One reader's statuses over a set of readings, against who played. */
export interface NewsClaimTally {
  /** right / (right + wrong); None with neither */
  accuracy: number | null;
  /** Questionable, graded neither way */
  open: number;
  /** The game's stats are not in */
  pending: number;
  /** Readings it gave a status for */
  read: number;
  right: number;
  wrong: number;
}

/** What the model's claims would have been at another floor for states_status. */
export interface NewsClaimFloor {
  accuracy: number | null;
  claims: number;
  /** The floor the reader uses today */
  current: boolean;
  right: number;
  states_min: number;
  wrong: number;
}

/** One news source's readings. */
export interface NewsClaimSource {
  jev: NewsClaimTally;
  readings: number;
  resolver: NewsClaimTally;
  source: string;
}

/** One of the five words, as the model claimed it. */
export interface NewsClaimWord {
  claims: number;
  /** Claims whose game has been played */
  graded: number;
  /** played / graded; None with nothing graded */
  play_share: number | null;
  /** Graded claims whose player played */
  played: number;
  status: string;
}

/** Response for GET /v1/dashboard/availability/status-chances. */
export interface StatusChancesResponse {
  data: StatusChances;
  message: string;
  status: string;
}

export interface StatusChances {
  /** False until a covered date's games have their lines in */
  available: boolean;
  /** Covered game dates with graded players */
  dates: number;
  days: number;
  /** The table fitted by status and role beats the fixed one on held-out dates at both reads */
  gate_met: boolean;
  /** (RFC 3339) */
  generated_at: string;
  /** How many samples of the fixed table each fitted chance starts from */
  prior: number;
  reads: StatusChanceRead[];
  /** A regular played `role_games` games in the `role_days` days before the date */
  role_days: number;
  role_games: number;
  /** ...averaging at least this many minutes in them */
  role_minutes: number;
  /** (YYYY-MM-DD) */
  since: string;
  /** (YYYY-MM-DD) */
  until: string;
}

export interface StatusChanceRead {
  check: StatusChanceCheck;
  /** morning: the verdict at 10 AM ET; tip: at the tip */
  read: "morning" | "tip";
  /** The fixed table's order, then the statuses that set no cap */
  statuses: StatusChance[];
}

/** The held-out check: fit on the earlier dates, score both tables on the later ones. */
export interface StatusChanceCheck {
  /** brier_role < brier_fixed */
  beats_fixed: boolean;
  /** The fixed table's Brier score on the later dates */
  brier_fixed: number | null;
  /** The table fitted by status and role, scored the same */
  brier_role: number | null;
  /** The table fitted by status alone, scored the same */
  brier_status: number | null;
  /** Capped-status samples the check's table was fitted on */
  fit_players: number;
  /** (YYYY-MM-DD) */
  fit_since: string | null;
  /** (YYYY-MM-DD) */
  fit_until: string | null;
  /** brier_role < brier_status */
  role_helps: boolean;
  /** Capped-status samples both tables were scored on */
  test_players: number;
  /** (YYYY-MM-DD) */
  test_since: string | null;
  /** (YYYY-MM-DD) */
  test_until: string | null;
}

/** One status at one read. */
export interface StatusChance {
  everyone: StatusGroup;
  /** The fixed table's cap; None for a status that sets none */
  fixed: number | null;
  others: StatusGroup;
  /** Players in a regular role on the date (see `role_*`) */
  regulars: StatusGroup;
  status: string;
}

/** One status at one read, for one group of players. */
export interface StatusGroup {
  /** The share pulled toward the fixed table by `prior` samples; None for a status that sets no cap */
  fitted: number | null;
  /** Of those, how many played */
  played: number;
  /** Graded (player, game date) pairs with this status at the read */
  players: number;
  /** played / players; None when no player had it */
  share: number | null;
}

/** Response for GET /v1/dashboard/freshness. */
export interface FreshnessResponse {
  data: FreshnessData;
  message: string;
  status: string;
}

export interface FreshnessData {
  /** (RFC 3339) */
  fetched_at: string;
  /** (YYYY-MM-DD) */
  next_game_date: string | null;
  phase: "preseason" | "regular" | "offseason";
  /** (YYYY-MM-DD) */
  post_game_due: string | null;
  /** (YYYY-MM-DD) */
  pre_game_due: string | null;
  season: string;
  /** (YYYY-MM-DD) */
  settled_through: string;
  tables: TableFreshness[];
  /** (YYYY-MM-DD) */
  today: string;
}

/** What date one table runs through, when it was last written, and the verdict. */
export interface TableFreshness {
  category: string;
  date_column: string | null;
  error: string | null;
  /** (YYYY-MM-DD) */
  expected_date: string | null;
  /** (YYYY-MM-DD) */
  latest_date: string | null;
  /** (RFC 3339) */
  latest_written_at: string | null;
  pipelines: TableWriter[];
  rows_estimate: number | null;
  state: "fresh" | "stale" | "idle" | "empty" | "unjudged" | "error";
  table: string;
  write_column: string | null;
}

/** A registered pipeline that writes a table. */
export interface TableWriter {
  display_name: string;
  name: string;
}

/** Response for GET /v1/dashboard/latency. */
export interface LatencyResponse {
  data: LatencyOverview;
  message: string;
  status: string;
}

export interface LatencyOverview {
  /** False until the backend's migration has created the metrics tables */
  available: boolean;
  /** The numbers are the daily totals': percentiles within 5%, and not who asked or where the time went */
  by_day: boolean;
  /** Of all services: each one, the busiest first */
  by_service: ServiceLatency[];
  /** Most total time first (requests × mean) */
  routes: RouteLatency[];
  /** Whose requests these are: a service's, or `all` of theirs */
  service: string;
  /** Every service that measures its requests */
  services: string[];
  /** (RFC 3339) */
  since: string;
  /** What else they time, in ms, the slowest first */
  timed: TimedMetric[];
  totals: LatencyStats;
  /** (RFC 3339) */
  until: string;
  window: "1h" | "24h" | "7d" | "30d";
}

/** All of one service's requests over the window. */
export interface ServiceLatency {
  /** Requests answered with a 5xx */
  errors: number;
  max_ms: number | null;
  mean_ms: number | null;
  p50_ms: number | null;
  p95_ms: number | null;
  p99_ms: number | null;
  requests: number;
  service: string;
}

/** One route (method + path template) over the window. */
export interface RouteLatency {
  /** The trip between the browser and the api, ms per request: setup, transit, queued */
  browser: { [key: string]: number };
  /** Requests a page sent its own timing back for */
  browser_requests: number;
  /** Mean calls per request, by bucket */
  calls: { [key: string]: number };
  /** Requests answered with a 5xx */
  errors: number;
  max_ms: number | null;
  mean_ms: number | null;
  method: string;
  /** Mean ms per request, by bucket then phase on the wire; a bucket's phases add up to its part */
  network: { [key: string]: { [key: string]: number } };
  /** Requests that recorded their phases on the wire: what network and new_connections average over */
  network_requests: number;
  /** Mean connections opened per request, by bucket (not rounded: a busy route opens few) */
  new_connections: { [key: string]: number };
  /**
   * What opening one connection cost, by bucket: its Connect and TLS time over the connections it
   * opened, from the window's totals
   */
  open_ms: { [key: string]: number };
  p50_ms: number | null;
  p95_ms: number | null;
  p99_ms: number | null;
  /** Mean ms per request, by bucket; sums to mean_ms */
  parts: { [key: string]: number };
  /** How many different people asked, where the service knows who does */
  people: number;
  requests: number;
  route: string;
  service: string;
  /**
   * Mean ms per request on our own network, by bucket: a share of that bucket's part, never added to
   * it
   */
  wire: { [key: string]: number };
  /** Requests that recorded their time on our own network */
  wire_requests: number;
}

/** Something else that a service times: a call to another, a job, a model's answer. */
export interface TimedMetric {
  about: string;
  failed: number;
  max_ms: number | null;
  name: string;
  p50_ms: number | null;
  p95_ms: number | null;
  points: number;
  service: string;
}

/** Response times over a set of requests. Percentiles are None with no requests. */
export interface LatencyStats {
  /** Requests answered with a 5xx */
  errors: number;
  max_ms: number | null;
  mean_ms: number | null;
  p50_ms: number | null;
  p95_ms: number | null;
  p99_ms: number | null;
  requests: number;
}

/** Response for GET /v1/dashboard/latency/questions. */
export interface QuestionsResponse {
  data: QuestionsOverview;
  message: string;
  status: string;
}

export interface QuestionsOverview {
  /** False until the backend's migration has created the metrics tables */
  available: boolean;
  /** The newest first */
  failures: FailedQuestion[];
  /** The one asked most first */
  questions: Question[];
  /** (RFC 3339) */
  since: string;
  /** (RFC 3339) */
  until: string;
  window: "1h" | "24h" | "7d" | "30d";
}

export interface FailedQuestion {
  /** (RFC 3339) */
  at: string;
  /** What it was asked for: the caller, a league, a team, sizes */
  detail: { [key: string]: unknown };
  /** How long the backend waited */
  ms: number | null;
  question: string;
  /** The status it answered with, or the kind of error */
  why: string;
}

/**
 * One question that the backend asks the features service (stream_plan, day_plan, ...), over the
 * window.
 */
export interface Question {
  answered: number;
  /** Asked, and got no answer that could be used */
  failed: number;
  /** (RFC 3339) */
  last_at: string;
  /** Not asked, because the service had just been too slow */
  not_asked: number;
  question: string;
  /** The service's own time, where it says it */
  service: QuestionTimes;
  /** As the backend saw it, the way there and back included */
  trip: QuestionTimes;
}

/** Over the answers of the window. None with no answer. */
export interface QuestionTimes {
  p50_ms: number | null;
  p95_ms: number | null;
}

/** Response for GET /v1/dashboard/latency/route. */
export interface RouteLatencyResponse {
  data: RouteLatencyDetail;
  message: string;
  status: string;
}

export interface RouteLatencyDetail {
  available: boolean;
  bin_seconds: number;
  /**
   * It had too many requests to read them, so the numbers are the daily totals': percentiles within
   * 5%, and not who asked or where the time went
   */
  by_day: boolean;
  /** None when the route had no requests in the window */
  route: RouteLatency | null;
  series: LatencyBin[];
  service: string;
  /** (RFC 3339) */
  since: string;
  /** The slowest requests in the window, slowest first; none by day */
  slowest: SlowRequest[];
  /**
   * Browsers sent too many timings in the window to look for this route's, so no `browser` here has
   * any
   */
  trips_left_out: boolean;
  /** (RFC 3339) */
  until: string;
  window: "1h" | "24h" | "7d" | "30d";
}

/** One slice of the window. Empty slices are included, with no percentiles. */
export interface LatencyBin {
  /** Start of the slice (RFC 3339) */
  at: string;
  /** The trip between the browser and the api, ms per request that sent one */
  browser: { [key: string]: number };
  errors: number;
  p50_ms: number | null;
  p95_ms: number | null;
  /** Mean ms per request, by bucket */
  parts: { [key: string]: number };
  requests: number;
  /** Mean ms per request on our own network, by bucket */
  wire: { [key: string]: number };
}

export interface SlowRequest {
  /** The trip between the browser and the api, when the page sent it */
  browser: { [key: string]: number };
  calls: { [key: string]: number };
  duration_ms: number;
  /** ms by bucket then phase */
  network: { [key: string]: { [key: string]: number } };
  /** Connections opened, by bucket */
  new_connections: { [key: string]: number };
  parts: { [key: string]: number };
  /** (RFC 3339) */
  started_at: string;
  status_code: number;
  /** Set when the request's trace went to Railway */
  trace_id: string | null;
  version: string | null;
  /** ms on our own network, by bucket */
  wire: { [key: string]: number };
}

export interface MetricsResponse {
  data: MetricsOverview;
  message: string;
  status: string;
}

export interface MetricsOverview {
  /** The open ones first, then those closed in the window */
  alerts: MetricAlert[];
  /** False until the backend has made the tables */
  available: boolean;
  /** How many closed in the window. `alerts` has the latest 100 of them */
  closed_alerts: number;
  metrics: MetricSummary[];
  /** (YYYY-MM-DD) */
  since: string;
  /** (YYYY-MM-DD) */
  until: string;
  window: "7d" | "30d" | "90d";
}

/** One problem, from when a rule found it until it was over. */
export interface MetricAlert {
  /** (RFC 3339) */
  closed_at: string | null;
  closed_by: string | null;
  /** How many failed, or were over the limit. None for silent */
  failures: number;
  id: number;
  /** The kind of the rule that found it, as a rule has it */
  kind: string;
  /** The latest that it counted (RFC 3339) */
  last_at: string;
  level: string;
  metric: string;
  /** (RFC 3339) */
  opened_at: string;
  /** A warning that came back within a day, so nobody was told */
  quiet: boolean;
  service: string;
  /** Empty when the rule looks across subjects */
  subject: string;
  title: string;
  /** (RFC 3339) */
  told_open_at: string | null;
  what_to_do: string;
  why: string | null;
}

/** One metric over the window. */
export interface MetricSummary {
  about: string;
  /** Oldest first */
  days: MetricDay[];
  failed: number;
  /** When its service stopped measuring it (RFC 3339) */
  gone_at: string | null;
  /** The last day it had a point, of any window (YYYY-MM-DD) */
  last_day: string | null;
  longest: number | null;
  name: string;
  ok: number;
  /** Read from the daily histograms, so within 5% */
  p50: number | null;
  p95: number | null;
  refused: number;
  rules: MetricRule[];
  service: string;
  /** What its subjects are: a job, a route, a source */
  subject: string;
  unit: string;
}

/** One UTC day. A day that nothing was measured on is there too, with zeros. */
export interface MetricDay {
  /** (YYYY-MM-DD) */
  day: string;
  failed: number;
  ok: number;
  refused: number;
}

/** When a metric is a problem, as the service that measures it declared it. */
export interface MetricRule {
  /** The label whose values the failures have to differ in */
  across: string | null;
  /** How many failed or were slow. 1 for silent, which counts none */
  count: number;
  do: string;
  /** silent: how long nothing may come */
  hours: number | null;
  /** in_a_row, often, over or silent. moxie's README has what each is */
  kind: string;
  level: string;
  /** over: what the value may not be over, in the metric's unit */
  limit: number | null;
  /** often and over: of how many, the last ones */
  of: number | null;
  /** Which subjects it is for. Empty: every one no other rule names */
  subjects: string[];
  title: string;
}

export interface MetricsNowResponse {
  data: MetricsNow;
  message: string;
  status: string;
}

export interface MetricsNow {
  /** The open ones, the newest first */
  alerts: MetricAlert[];
  /** False until the backend has made the tables */
  available: boolean;
  /** Those with a point in the last 24 hours */
  metrics: MetricNow[];
  /** Every service that says what it measures */
  services: string[];
  /** (RFC 3339) */
  since: string;
  /** (RFC 3339) */
  until: string;
  up: ServiceUp[];
}

/** One metric over the last 24 hours, read from its points. */
export interface MetricNow {
  failed: number;
  /** How many of those failed */
  failed_hours: number[];
  /** How many points in each of the 24 hours, oldest first */
  hours: number[];
  /** Its latest point (RFC 3339) */
  last_at: string;
  longest: number | null;
  name: string;
  ok: number;
  /** Read from the daily histograms, so within 5% */
  p50: number | null;
  p95: number | null;
  refused: number;
  service: string;
  unit: string;
}

/**
 * The last answer of one service to whoever asks it whether it is up: gofer's watcher, and for
 * Postgres we ourselves.
 */
export interface ServiceUp {
  /** (RFC 3339) */
  at: string;
  /** How long the answer took */
  ms: number | null;
  /** As the watcher names it */
  service: string;
  /** unknown: nobody has said for a while, so it is the asking that stopped */
  state: "up" | "down" | "unknown";
  /** Why it isn't up */
  why: string | null;
}

export interface MetricResponse {
  data: MetricDetail;
  message: string;
  status: string;
}

export interface MetricDetail {
  alerts: MetricAlert[];
  available: boolean;
  /** How many closed in the window. `alerts` has the latest 100 of them */
  closed_alerts: number;
  /** None when no service measures it */
  metric: MetricSummary | null;
  /** The newest first */
  points: MetricPoint[];
  /**
   * The first day they were looked for on: later than `since` when there may be more before it
   * (YYYY-MM-DD)
   */
  points_since: string | null;
  /** The most common first */
  reasons: MetricReason[];
  /** The first day they are of: later than `since` when there were too many points to read (YYYY-MM-DD) */
  reasons_since: string | null;
  /** (YYYY-MM-DD) */
  since: string;
  /** Those with the most failures first */
  subjects: MetricSubject[];
  /** (YYYY-MM-DD) */
  until: string;
  window: "7d" | "30d" | "90d";
}

/** One thing that happened. */
export interface MetricPoint {
  /** (RFC 3339) */
  at: string;
  detail: unknown | null;
  id: string;
  labels: { [key: string]: string };
  outcome: "ok" | "refused" | "failed";
  /** How many it counts for, where only a share is sent */
  stands_for: number;
  subject: string;
  value: number | null;
  why: string | null;
}

/** Why points were refused or failed, and how many times each. */
export interface MetricReason {
  /** (RFC 3339) */
  last_at: string;
  outcome: "ok" | "refused" | "failed";
  points: number;
  why: string;
}

/** One subject of a metric over the window: this job, that source. */
export interface MetricSubject {
  failed: number;
  /** (YYYY-MM-DD) */
  last_day: string;
  longest: number | null;
  ok: number;
  /** Read from the daily histograms, so within 5% */
  p50: number | null;
  p95: number | null;
  refused: number;
  subject: string;
}

/** Response for GET /v1/dashboard/model. */
export interface ModelScorecardResponse {
  data: ModelScorecard;
  message: string;
  status: string;
}

export interface ModelScorecard {
  against_average: ModelAgainstAverage[];
  /** False until a night has been scored */
  available: boolean;
  /** Oldest first */
  by_night: ModelNight[];
  chance: ModelChance | null;
  /** The surest first */
  chance_bins: ModelChanceBin[];
  /** The days read; None for the whole season */
  days: number | null;
  /** How long before each night its lines were stored */
  days_ahead: number;
  finding_days: number;
  /** Always over the last `finding_days` days of each night's own morning, whatever is asked */
  findings: ModelFinding[];
  /** (RFC 3339) */
  generated_at: string;
  groups: ModelGroup[];
  minutes: ModelMeasure | null;
  nights: number;
  played: number;
  /** Every player whose team played, summed over the nights */
  players: number;
  points: ModelMeasure | null;
  /** The points miss had his minutes been known: what is left once playing time is right */
  points_at_his_minutes: ModelMeasure | null;
  /** (RFC 3339) */
  scored_at: string | null;
  season: string;
  /** (YYYY-MM-DD) */
  since: string | null;
  stats: ModelMeasure[];
  /** (YYYY-MM-DD) */
  until: string | null;
  /** What the newest night's lines were built with */
  version: string | null;
}

/** The line beside the simplest one there is, over the players with five games or more. */
export interface ModelAgainstAverage {
  average_lean: number;
  /** The same for each player's average so far this season */
  average_typical: number;
  /** points or minutes */
  key: string;
  lean: number;
  lines: number;
  /** The typical miss, big ones counting for more (root mean square) */
  typical: number;
}

/** One night in the chart. */
export interface ModelNight {
  /** (YYYY-MM-DD) */
  game_date: string;
  lines: number;
  minutes_lean: number | null;
  /**
   * When the lines came from other weights than the night before's: what is new in them (empty when
   * some were only taken out). The chances by status, refitted daily, don't count
   */
  new_weights: string[] | null;
  points_lean: number | null;
  points_miss: number | null;
  /** The points lean over the four weeks ending this night */
  trailing_lean: number | null;
  /** What the lines were built with */
  version: string;
}

/** The chance to play, over every player whose team played. */
export interface ModelChance {
  /** The average squared gap between the chance and what happened: 0 is perfect */
  brier: number;
  clear: boolean;
  lean: number;
  noise: number | null;
  /** The share who played */
  played: number;
  players: number;
  /** The average chance said */
  said: number;
}

/** The players said to play about this often. */
export interface ModelChanceBin {
  clear: boolean;
  from_chance: number;
  noise: number | null;
  played: number;
  players: number;
  said: number;
  to_chance: number;
}

/** Something wrong with the model that has lasted. */
export interface ModelFinding {
  detail: string;
  key: string;
  title: string;
}

/** The players alike in one way. */
export interface ModelGroup {
  /** minutes (said), age, games (played this season) or missed (in a row) */
  by: string;
  chance: ModelChance;
  key: string;
  minutes: ModelMeasure | null;
  /** None when none of them played */
  points: ModelMeasure | null;
}

/** One measure over the lines of the players who played, as averages a line. */
export interface ModelMeasure {
  /** The lean is at least twice its noise */
  clear: boolean;
  had: number;
  /** points, minutes, points_at_his_minutes or a stat */
  key: string;
  /** said - had: over 0, the model runs high */
  lean: number;
  lines: number;
  /** How far off a line is, whichever way */
  miss: number;
  /** How far the lean could be off by luck (one standard error); None from a single night */
  noise: number | null;
  said: number;
}

export interface ModelIdeasResponse {
  data: ModelIdeas;
  message: string;
  status: ApiStatus;
}

export interface ModelIdeas {
  earlier: ModelIdeaEarlier[];
  ideas: ModelIdea[];
  /** The weights the engine prices on */
  model: string;
}

/** An idea measured before the scoreboard, on the next game's line alone. */
export interface ModelIdeaEarlier {
  /** How much smaller the typical miss was with it, as a share */
  gain: number;
  group: string;
  /** Told apart from luck, and enough to matter */
  helps: boolean;
  high: number;
  low: number;
  name: string;
}

export interface ModelIdea {
  /** What it is meant to move: its values are picked on this */
  aim: "points" | "minutes" | "chance";
  id: string;
  /** live: a part of the model, tried by taking it away */
  kind: "new" | "live";
  name: string;
  /** What the engine has to learn before it can be tried */
  needs: string | null;
  /** The newest first */
  runs: ModelIdeaRun[];
  /** The day a live part went live, when it is known (YYYY-MM-DD) */
  since: string | null;
  why: string;
}

/** One run of an idea over past seasons. */
export interface ModelIdeaRun {
  /** The seasons whose values, picked on all the others, were those too */
  agreed: number;
  board: ModelIdeaMark[];
  /** It was held to the model that is live now */
  current: boolean;
  groups: ModelIdeaGroup[];
  lines: number;
  nights: number;
  /** (YYYY-MM-DD) */
  on: string;
  seasons: string[];
  /** The best of them over every season: what would go live, or what takes a live part away */
  values: { [key: string]: number };
  /** The sets of values it was tried with */
  variants: number;
  verdict: "better" | "mixed" | "same" | "worse";
}

/** One line of the scoreboard. */
export interface ModelIdeaMark {
  /** The seasons it is better in */
  better: number;
  figure: "points" | "minutes" | "points_at_his_minutes" | "chance" | "games" | "pickups" | "close_calls";
  /** How much better the model is with it, as a share: under 0 is worse */
  gain: number;
  /** How far luck alone moves that share (one standard error) */
  noise: number;
  /**
   * better or worse: three times the noise, in three seasons of four; maybe: twice; same: neither, or
   * too small to matter
   */
  reads: "better" | "maybe_better" | "same" | "maybe_worse" | "worse";
  seasons: number;
  /** tonight: priced that morning; tipoff: the same nights as the lineups lock */
  when: "tonight" | "tipoff" | "week" | "month" | "rest_of_season";
  with_it: number;
  /** A typical miss, Brier's score for a chance, points a pickup, or a share of calls */
  without: number;
}

/** Tonight's points for the players alike in one way. */
export interface ModelIdeaGroup {
  /** The seasons it is better in */
  better: number;
  /** average_minutes, age, games (played this season) or missed (in a row) */
  by: string;
  /** How much better the model is with it, as a share: under 0 is worse */
  gain: number;
  key: string;
  /** How far luck alone moves that share (one standard error) */
  noise: number;
  /**
   * better or worse: three times the noise, in three seasons of four; maybe: twice; same: neither, or
   * too small to matter
   */
  reads: "better" | "maybe_better" | "same" | "maybe_worse" | "worse";
  seasons: number;
  with_it: number;
  /** A typical miss, Brier's score for a chance, points a pickup, or a share of calls */
  without: number;
}

/** Response for GET /v1/dashboard/model/lines. */
export interface LineSeasonResponse {
  data: LineSeason;
  message: string;
  status: string;
}

export interface LineSeason {
  /** What a line's numbers are, in order: points (fantasy), min, pts, ... */
  figures: string[];
  /** How many days they are read over */
  finding_days: number;
  /** What has been wrong with the model for weeks */
  findings: ModelFinding[];
  /** Oldest first */
  nights: LineNight[];
  /** Everyone with a line this season, by name */
  players: LineName[];
  season: string;
  steps: LineStep[];
}

/** A night's lines, summed over the players who played. */
export interface LineNight {
  actual: number[];
  /** What went live in the model between the night before and this one */
  changes: string[];
  /** (YYYY-MM-DD) */
  game_date: string;
  /** Players who played */
  lines: number;
  projected: number[];
  /** The squares of the misses */
  squared: number[];
  /** None: the night was scored without them */
  steps: LineSteps | null;
}

/** A night's lines after each step, in the order of `LineSeason.steps`. */
export interface LineSteps {
  /** Summed over the players who played, a list of figures a step */
  after: number[][];
  /** The squares of the misses left, summed */
  squared: number[][];
}

export interface LineName {
  name: string;
  player_id: number;
  team: string;
}

/** One of the steps a projection is built in. */
export interface LineStep {
  /** The adopted ideas behind it; empty when the engine did not tell them */
  ideas: LineIdea[];
  key: string;
  name: string;
  /** What it does, in a line */
  what: string;
}

/** A live part of the model: an idea that was adopted. */
export interface LineIdea {
  id: string;
  name: string;
  short: string;
  /** (YYYY-MM-DD) */
  since: string | null;
}

/** Response for GET /v1/dashboard/model/lines/nights/{game_date}. */
export interface LineNightResponse {
  data: LineNightDetail;
  message: string;
  status: string;
}

export interface LineNightDetail {
  /** (YYYY-MM-DD) */
  game_date: string;
  players: LinePlayer[];
  /**
   * The steps its players' own are told in, by key. Where they are not those of `LineSeason.steps`,
   * the night is still told in an older model's
   */
  steps: string[];
}

export interface LinePlayer {
  /** None: he did not play */
  actual: number[] | null;
  /** That he plays, as it was said that morning */
  chance: number;
  name: string;
  player_id: number;
  projected: number[];
  /** His line after each of the night's steps. None: not told for him that night */
  steps: number[][] | null;
  team: string;
}

/** Response for GET /v1/dashboard/model/lines/players/{player_id}. */
export interface LinePlayerResponse {
  data: LinePlayerDetail;
  message: string;
  status: string;
}

export interface LinePlayerDetail {
  name: string;
  /** Oldest first */
  nights: LinePlayerNight[];
  player_id: number;
  team: string;
}

export interface LinePlayerNight {
  /** None: he did not play */
  actual: number[] | null;
  /** That he plays, as it was said that morning */
  chance: number;
  /** (YYYY-MM-DD) */
  game_date: string;
  projected: number[];
  team: string;
}

/** Response for GET /v1/dashboard/model/nights/{game_date}. */
export interface ModelNightResponse {
  data: ModelNightDetail;
  message: string;
  status: string;
}

export interface ModelNightDetail {
  /** (YYYY-MM-DD) */
  game_date: string;
  /** (YYYY-MM-DD) */
  next: string | null;
  /** The widest miss in points first, then those who sat, the surest to play first */
  players: ModelNightPlayer[];
  /** The scored night before this one (YYYY-MM-DD) */
  previous: string | null;
  version: string;
}

/** What was said of one player, and what he did. */
export interface ModelNightPlayer {
  chance: number;
  /** None: he did not play */
  had_minutes: number | null;
  had_points: number | null;
  minutes: number;
  name: string;
  player_id: number;
  points: number;
  /**
   * Every price his game had that day, oldest first and never empty: the morning's, then each one that
   * had moved enough to matter, until tip-off. `chance`, `minutes` and `points` above are the
   * morning's as stored, which is what the scores judge
   */
  prices: ModelPrice[];
  team: string | null;
}

/** What the model said of a player's game at one moment of the day. */
export interface ModelPrice {
  /** None: the morning's stored line, on a night whose prices were not kept (RFC 3339) */
  at: string | null;
  chance: number;
  minutes: number;
  points: number;
}

export interface ModelVersionsResponse {
  data: ModelVersions;
  message: string;
  status: ApiStatus;
}

export interface ModelVersions {
  /** The version it goes back to when that one is dropped. Null: that file */
  before: number | null;
  /** The version of the file the engine carries: what it prices from with none adopted */
  file: string;
  /** The version it prices from. Null: that file */
  in_force: number | null;
  /** The newest first */
  versions: ModelVersionEntry[];
}

/** One refit of the model, held to the version that was in force when it was fitted. */
export interface ModelVersionEntry {
  /** (RFC 3339) */
  adopted_at: string | null;
  /** trial: by itself, after its trial. dashboard: by hand */
  adopted_by: string | null;
  board: ModelIdeaMark[];
  /** (RFC 3339) */
  created_at: string;
  /** (RFC 3339) */
  dropped_at: string | null;
  groups: ModelIdeaGroup[];
  /** The version it was scored against. Null: the engine's own file */
  held_to: number | null;
  id: number;
  /** The engine prices from it */
  in_force: boolean;
  lines: number;
  /** The furthest first */
  moved: ModelVersionMoved[];
  nights: number;
  /**
   * It is a refit of the file the engine carries now. One of an older file lacks what the model gained
   * since, and can't be adopted
   */
  of_this_file: boolean;
  /** It is being tried on new games, and goes live by itself if it does no harm */
  on_trial: boolean;
  /** Better at something, and worse at nothing and for no group of players by more than 0.2% */
  passes: boolean;
  seasons: string[];
  /** How it did on new games. Null: no night yet, or never tried */
  trial: ModelVersionTrial | null;
  verdict: "better" | "mixed" | "same" | "worse";
}

/** One number of the model that a refit moved. */
export interface ModelVersionMoved {
  /** Where it sits in the engine's coefficients: minutes.half_life */
  name: string;
  now: number;
  /** How far that is: 1 is as far as the number could reasonably have been off by */
  steps: number;
  was: number;
}

/** A refit beside the numbers in force on the nights since it was made, which neither had seen. */
export interface ModelVersionTrial {
  /**
   * Points, minutes and the chance to play, priced that morning. Empty after one night, which says
   * nothing of luck
   */
  board: ModelIdeaMark[];
  lines: number;
  nights: string[];
  outcome: "running" | "held" | "harmed";
  /** How many nights a trial takes */
  takes: number;
}

/** Response for GET /v1/dashboard/pipelines/{name}/runs. */
export interface PipelineRunsResponse {
  data: PipelineRunsData;
  message: string;
  status: string;
}

export interface PipelineRunsData {
  /** (RFC 3339) */
  fetched_at: string;
  limit: number;
  pipeline: PipelineInfo;
  runs: PipelineRunEntry[];
  summary: RunsSummary;
}

/** What the registry says about one pipeline: its config, as the page shows it. */
export interface PipelineInfo {
  accepts_date: boolean;
  allow_concurrent: boolean;
  category: string;
  cron_job: string | null;
  depends_on: string[];
  description: string;
  display_name: string;
  earliest_run_time_cst: string | null;
  espn_gated: boolean;
  force_on_run: boolean;
  is_running: boolean;
  name: string;
  pre_game_window_minutes: number | null;
  target_table: string;
  trigger_endpoint: string;
}

/** One row of nba.pipeline_runs. */
export interface PipelineRunEntry {
  /** (RFC 3339) */
  completed_at: string | null;
  duration_seconds: number | null;
  error_message: string | null;
  id: string;
  records_processed: number;
  /** (RFC 3339) */
  started_at: string;
  status: string;
}

/** Over the runs returned (a window, newest first), not all time, but for last_success_at. */
export interface RunsSummary {
  failed: number;
  /** (RFC 3339) */
  last_success_at: string | null;
  max_duration_seconds: number | null;
  median_duration_seconds: number | null;
  /** (RFC 3339) */
  oldest_started_at: string | null;
  running: number;
  stuck: number;
  succeeded: number;
  success_rate: number | null;
  total: number;
}

/** Response for GET /v1/dashboard/projections. */
export interface ProjectionsResponse {
  data: ProjectionsData;
  message: string;
  status: string;
}

export interface ProjectionsData {
  coefficients_version: string;
  /** The confidence levels a season note accepts */
  confidences: string[];
  /** The ESPN snapshot the lines were read from (YYYY-MM-DD) */
  espn_as_of: string | null;
  /** The blend's default weight on ESPN's line */
  espn_weight: number;
  /** (RFC 3339) */
  fetched_at: string;
  /** The adjustment kinds the table accepts */
  kinds: string[];
  league: StandardLeague | null;
  /** The live projection's latest snapshot; None before the season's first (YYYY-MM-DD) */
  live_as_of: string | null;
  players: ProjectionRow[];
  /** The latest Court Vision snapshot in nba.player_projections (YYYY-MM-DD) */
  published_as_of: string | null;
  /** Whether the backend valued the pool */
  ranks_available: boolean;
  /** Why not, when it did not */
  ranks_reason: string | null;
  /** How long a season note runs before it must be read again, by default */
  review_days: number;
  season: string;
  /**
   * Players whose line here differs from the published snapshot (or is missing from it): 0 means the
   * board is reading exactly what this page shows
   */
  unpublished: number;
}

/** What the ranks were measured in. */
export interface StandardLeague {
  league_size: number;
  playoff_weeks: number[];
  playoff_weight: number;
  rounds: number;
}

/** One projected player: the four lines, his ranks, and his live adjustment. */
export interface ProjectionRow {
  adjustment: AdjustmentEntry | null;
  /** Age in the season being projected */
  age: number | null;
  /** The two combined, before any adjustment */
  blended: ProjectionLine;
  /** ESPN's projection, where ESPN has one */
  espn: ProjectionLine | null;
  /** ESPN's published draft ranks: points board and category board */
  espn_ranks: StandardRanks;
  /** ESPN's share of the blend: 0 with no ESPN line, 1 with no NBA history */
  espn_weight: number | null;
  /** With the live adjustment applied: what is published */
  final: ProjectionLine;
  /**
   * The live projection as stored this morning: his line in a game he plays, and the games he is
   * expected to play from here. None before the season's first snapshot
   */
  live: ProjectionLine | null;
  name: string;
  /** His live season note, with how it stands today */
  note: AdjustmentEntry | null;
  player_id: number;
  position: string | null;
  /** Court Vision's rank for the final line; nulls when the backend could not be asked */
  ranks: StandardRanks;
  /** Start years of the seasons the statistical line was built from */
  seasons: number[];
  /** History alone: three seasons, aged and regressed. None for a rookie. */
  statistical: ProjectionLine | null;
  team: string | null;
}

/** One version of one player's adjustment or season note (nba.projection_adjustments). */
export interface AdjustmentEntry {
  author: string;
  confidence: string | null;
  /** (RFC 3339) */
  created_at: string;
  depends_on_name: string | null;
  /** ... or until this teammate plays again */
  depends_on_player_id: number | null;
  evidence: EvidenceItem[];
  games: number | null;
  id: number;
  kind: string;
  minutes: number | null;
  note: string;
  rates: { [key: string]: number } | null;
  /** (YYYY-MM-DD) */
  return_date: string | null;
  /** (YYYY-MM-DD) */
  return_earliest: string | null;
  /** (YYYY-MM-DD) */
  return_latest: string | null;
  /** Past this day the note is no longer applied (YYYY-MM-DD) */
  review_date: string | null;
  /** preseason: an input to cv-projection. season: a dated note */
  scope: string;
  source_url: string | null;
  /** For the live season note: how it stands today */
  standing: NoteStanding | null;
  state: string;
  /** The minutes and usage hold through this day (YYYY-MM-DD) */
  until_date: string | null;
  usage: number | null;
}

/** A stored item a note rests on, kept as it read when the note was written. */
export interface EvidenceItem {
  headline: string | null;
  id: number | null;
  /** injury, availability, lineup, transaction, performance, rumor */
  kind: string | null;
  /** (RFC 3339) */
  published_at: string | null;
  /** espn_injuries, rotowire_rss, ... */
  source: string | null;
  /** news: an nba.news_items row */
  type: string;
  url: string | null;
}

/** How a live season note stands today (services.live_notes.standing). */
export interface NoteStanding {
  /** Its return date, or written-off season, still applies */
  games: boolean;
  /** Why a part, or all of it, no longer does */
  reasons: string[];
  /** Its minutes and usage still apply */
  role: boolean;
  /** in_force | review_due | ended */
  state: string;
}

/** One per-game stat line and the games it is expected over. */
export interface ProjectionLine {
  ast: number;
  blk: number;
  fg3a: number;
  fg3m: number;
  fga: number;
  fgm: number;
  fta: number;
  ftm: number;
  /** Expected games; None where the source has none */
  games: number | null;
  min: number | null;
  pts: number;
  reb: number;
  stl: number;
  tov: number;
}

/** A place in the standard league: 12 teams, ESPN's default points weights or 9-cat. */
export interface StandardRanks {
  categories: number | null;
  points: number | null;
}

export interface AnalystDigestResponse {
  data: AnalystDigest;
  message: string;
  status: string;
}

/** A morning of the analyst. */
export interface AnalystDigest {
  /** The morning shown; None before its first run (YYYY-MM-DD) */
  as_of: string | null;
  /** What the morning's reads cost */
  cost_usd: number;
  /** Reads by outcome */
  counts: { [key: string]: number };
  /** The mornings with reads, newest first */
  days: string[];
  /**
   * Whether, on the morning shown, its notes reached only the second projection and boards. False:
   * they were on the projection and boards everybody sees, and the second pair is the same morning
   * without them
   */
  in_shadow: boolean;
  /** The widest moves between the two points boards that morning */
  moved: DigestMove[];
  /** Notes of the analyst's standing today */
  notes_live: number;
  reads: DigestRead[];
  season: string;
  /** The morning of the newest second boards (YYYY-MM-DD) */
  second_as_of: string | null;
  spend: DigestSpend;
}

/** A player whose place on the points board the analyst's notes moved, his own note or a teammate's. */
export interface DigestMove {
  name: string;
  /** With them */
  noted: DigestSide;
  /** Without the analyst's notes */
  plain: DigestSide;
  player_id: number;
  team: string | null;
}

/** One player on one of the two projections, and where its boards rank him. */
export interface DigestSide {
  /** On the standard nine-category board */
  categories_rank: number | null;
  /** Games he is expected to play from here */
  games: number | null;
  /** A game, when he plays */
  minutes: number | null;
  /** Points a game, when he plays */
  points: number | null;
  /** On the standard points board */
  points_rank: number | null;
}

/** One read: why he was picked, what it came to, and what its notes move. */
export interface DigestRead {
  /** (YYYY-MM-DD) */
  as_of: string;
  cost_usd: number;
  /** What it says against the note written by hand, which is the one applied */
  disagrees: string | null;
  id: number;
  name: string;
  /** The note it left, as stored */
  note: AdjustmentEntry | null;
  /** Whether that note is still the analyst's live one */
  note_live: boolean;
  /**
   * Him with the analyst's notes applied: the second projection and boards while it is in shadow, what
   * everybody sees once it is live
   */
  noted: DigestSide | null;
  /** note | unchanged | none | retired | refused | declined | failed */
  outcome: string;
  /** Whether a note written by hand stands for him */
  owner_note: boolean;
  /**
   * Him without the analyst's notes: what everybody sees while it is in shadow, the second projection
   * and boards once it is live
   */
  plain: DigestSide | null;
  player_id: number;
  /** (RFC 3339) */
  read_at: string;
  reasons: DigestReason[];
  summary: string | null;
  team: string | null;
}

export interface DigestReason {
  /** note_due | status_changed | new_item | teammate_change | minutes_gap | rank_gap */
  rule: string;
  text: string;
}

/** The analyst's month, from the backend's ledger. None of it when the backend cannot be asked. */
export interface DigestSpend {
  available: boolean;
  enabled: boolean;
  model: string | null;
  month_cap_usd: number;
  month_spent_usd: number;
  prompt_version: string | null;
}

export interface NotePreviewRequest {
  /** The note to try. Omit (or null) to preview having none. */
  note?: NoteChange | null;
  player_id: number;
  /** As on a save: the default when omitted (YYYY-MM-DD) */
  review_date?: string | null;
}

/**
 * What a season note states. Minutes and usage are targets, in force while the role part holds; a
 * return date says he is out until then.
 */
export interface NoteChange {
  /** ... or until this teammate plays again, whichever comes first */
  depends_on_player_id?: number | null;
  /** Minutes a game while the note holds */
  minutes?: number | null;
  /** The season is written off */
  out_for_season?: boolean;
  /** The likely first game back: out until then (YYYY-MM-DD) */
  return_date?: string | null;
  /** The early end of the range around it (YYYY-MM-DD) */
  return_earliest?: string | null;
  /** The late end (YYYY-MM-DD) */
  return_latest?: string | null;
  /** The minutes and usage hold through this day (YYYY-MM-DD) */
  until_date?: string | null;
  /** His share of the offense against his usual one while it holds */
  usage?: number | null;
}

export interface NotePreviewResponse {
  data: NotePreview;
  message: string;
  status: string;
}

/**
 * One player's live projection this morning with his note as it is, and as the note tried would leave
 * it.
 */
export interface NotePreview {
  after: LiveSide;
  /** (YYYY-MM-DD) */
  as_of: string;
  before: LiveSide;
  player_id: number;
  /** How the note tried would stand today; None when previewing having none */
  standing: NoteStanding | null;
}

/** One player's live projection: the stored line, and the stretches it averages. */
export interface LiveSide {
  /** A game he plays, and the games he is expected to play from here */
  line: ProjectionLine;
  stretches: LiveStretch[];
}

/** A run of his team's remaining games he is expected to play alike. */
export interface LiveStretch {
  /** That he plays each, on average: a second night's own is lower */
  chance: number;
  /** (YYYY-MM-DD) */
  first: string;
  /** His team's games in the stretch */
  games: number;
  /** (YYYY-MM-DD) */
  last: string;
  minutes: number;
  /** His share of the offense against his usual one */
  usage: number;
}

export interface PreviewRequest {
  /** The adjustment to try. Omit (or null) to preview having none. */
  adjustment?: AdjustmentChange | null;
  player_id: number;
}

/** The numbers an adjustment sets. Minutes and games are targets, not deltas. */
export interface AdjustmentChange {
  /** Target games played */
  games?: number | null;
  /** Target minutes per game */
  minutes?: number | null;
  /** Per-stat multipliers on the final line, e.g. {"blk": 1.1} */
  rates?: { [key: string]: number } | null;
  /** First game back: games are capped at the ones his team plays from then (YYYY-MM-DD) */
  return_date?: string | null;
  /** Multiplier on scoring and playmaking together (pts, makes and attempts, ast, tov) */
  usage?: number | null;
}

export interface PreviewResponse {
  data: ProjectionPreview;
  message: string;
  status: string;
}

/** One player's published line and ranks, and what they would be under the edit. */
export interface ProjectionPreview {
  after: PreviewSide;
  before: PreviewSide;
  player_id: number;
  ranks_available: boolean;
  ranks_reason: string | null;
}

export interface PreviewSide {
  final: ProjectionLine;
  ranks: StandardRanks;
}

/** A new version of a player's adjustment. Saving supersedes the live one. */
export interface AdjustmentSave {
  /** Left out, it reads as "dashboard". */
  author?: string;
  /** Target games played */
  games?: number | null;
  kind: "year2" | "trade" | "role" | "injury_return" | "injury_current" | "age" | "other";
  /** Target minutes per game */
  minutes?: number | null;
  /** Why — the judgment being recorded */
  note: string;
  /** Per-stat multipliers on the final line, e.g. {"blk": 1.1} */
  rates?: { [key: string]: number } | null;
  /** First game back: games are capped at the ones his team plays from then (YYYY-MM-DD) */
  return_date?: string | null;
  /** The report it came from */
  source_url?: string | null;
  /** Multiplier on scoring and playmaking together (pts, makes and attempts, ast, tov) */
  usage?: number | null;
}

export interface AdjustmentSavedResponse {
  data: AdjustmentSaved;
  message: string;
  status: string;
}

/** What a save or a retire did: the table write, and the republish that followed. */
export interface AdjustmentSaved {
  /** The new live adjustment; None after a retire */
  adjustment: AdjustmentEntry | null;
  pipeline: PipelineResult | null;
  player_id: number;
  /** Whether cv-projection republished the board's snapshot */
  published: boolean;
}

/** Result of a single pipeline execution */
export interface PipelineResult {
  completed_at?: string | null;
  /** Left out, it reads as true. */
  done?: boolean;
  duration_seconds?: number | null;
  error?: string | null;
  message: string;
  partial?: boolean;
  records_failed?: number;
  records_processed?: number | null;
  records_skipped?: number;
  started_at: string;
  status: ApiStatus;
}

export interface AdjustmentHistoryResponse {
  data: AdjustmentHistory;
  message: string;
  status: string;
}

export interface AdjustmentHistory {
  player_id: number;
  season: string;
  /** Every version, newest first */
  versions: AdjustmentEntry[];
}

export interface PlayerNewsResponse {
  data: PlayerNews;
  message: string;
  status: string;
}

export interface PlayerNews {
  /** His recent stored news, newest first: what a note can cite */
  items: EvidenceItem[];
  player_id: number;
}

/** A new version of a player's season note. Saving supersedes his live one. */
export interface NoteSave {
  /** Left out, it reads as "dashboard". */
  author?: string;
  confidence?: "confirmed" | "likely" | "possible" | null;
  /** ... or until this teammate plays again, whichever comes first */
  depends_on_player_id?: number | null;
  /** The stored news items it rests on (nba.news_items ids) */
  evidence_news_ids?: number[];
  kind: "year2" | "trade" | "role" | "injury_return" | "injury_current" | "age" | "other";
  /** Minutes a game while the note holds */
  minutes?: number | null;
  /** Why: the fact being recorded */
  note: string;
  /** The season is written off */
  out_for_season?: boolean;
  /** The likely first game back: out until then (YYYY-MM-DD) */
  return_date?: string | null;
  /** The early end of the range around it (YYYY-MM-DD) */
  return_earliest?: string | null;
  /** The late end (YYYY-MM-DD) */
  return_latest?: string | null;
  /** Read again by this day; past it the note is not applied. Default: two weeks on (YYYY-MM-DD) */
  review_date?: string | null;
  /** The report it came from */
  source_url?: string | null;
  /** The minutes and usage hold through this day (YYYY-MM-DD) */
  until_date?: string | null;
  /** His share of the offense against his usual one while it holds */
  usage?: number | null;
}

export interface NoteSavedResponse {
  data: NoteSaved;
  message: string;
  status: string;
}

/** What a save or a retire of a season note did: the table write, and the rebuild that followed. */
export interface NoteSaved {
  /** The new live note; None after a retire */
  note: AdjustmentEntry | null;
  pipeline: PipelineResult | null;
  player_id: number;
  /** Whether the day's live projection was rebuilt with it */
  rebuilt: boolean;
}

/** Response for GET /v1/dashboard/quality. */
export interface QualityOverviewResponse {
  data: QualityOverviewData;
  message: string;
  status: string;
}

export interface QualityOverviewData {
  checks: QualityCheckRow[];
  /** (RFC 3339) */
  fetched_at: string;
  limit: number;
  runs: QualityRunEntry[];
}

/** A check with its result in each run of the window. */
export interface QualityCheckRow {
  against: string[];
  failure_message: string;
  group: string;
  name: string;
  pipelines: string[];
  results: (string | null)[];
  severity: string;
  sql: string;
  table: string;
}

/** Summary of a data quality run. */
export interface QualityRunEntry {
  completed_at: string | null;
  duration_seconds: number | null;
  error_message: string | null;
  failed_checks: number;
  passed_checks: number;
  run_id: string;
  started_at: string;
  status: string;
  total_checks: number;
  triggered_by: string | null;
}

/** Response for GET /v1/dashboard/quality/runs/{run_id}. */
export interface QualityRunDetailResponse {
  data: QualityRunDetailData;
  message: string;
  status: string;
}

export interface QualityRunDetailData {
  checks: QualityCheckOutcome[];
  /** (RFC 3339) */
  fetched_at: string;
  newer_run_id: string | null;
  older_run_id: string | null;
  run: QualityRunEntry;
}

/** One check's result in one run, with its definition when it still exists. */
export interface QualityCheckOutcome {
  check_name: string;
  definition: QualityCheckInfo | null;
  details: { [key: string]: unknown } | null;
  duration_ms: number | null;
  failures: number;
  message: string | null;
  severity: string;
  status: string;
}

/** A quality check as it is defined in code: what it asserts and what it guards. */
export interface QualityCheckInfo {
  against: string[];
  failure_message: string;
  group: string;
  name: string;
  pipelines: string[];
  severity: string;
  sql: string;
  table: string;
}

/** Response for GET /v1/dashboard/scheduler. */
export interface SchedulerRunsResponse {
  data: SchedulerRunsData;
  message: string;
  status: string;
}

/** Gofer job runs over a chosen window, for the scheduler timeline. */
export interface SchedulerRunsData {
  bucket_seconds: number | null;
  buckets: SchedulerBucket[] | null;
  /** (RFC 3339) */
  fetched_at: string;
  hours: number;
  runs: CronJobRunEntry[];
  truncated: boolean;
}

/** One job's runs in one column of the scheduler timeline, counted. */
export interface SchedulerBucket {
  failed: number;
  /** (RFC 3339) */
  first_triggered_at: string;
  job_name: string;
  /** (RFC 3339) */
  last_triggered_at: string;
  retried: number;
  runs: number;
  /** (RFC 3339) */
  start: string;
}

/** A single cron job run record returned by the API. */
export interface CronJobRunEntry {
  attempts: number;
  /** (RFC 3339) */
  completed_at: string;
  duration_ms: number;
  duration_seconds: number;
  error_message: string | null;
  http_status: number | null;
  id: string;
  job_name: string;
  response_snippet: string | null;
  result: string;
  /** (RFC 3339) */
  triggered_at: string;
}

/** Response for GET /v1/dashboard/services. */
export interface ServicesResponse {
  data: ServicesData;
  message: string;
  status: string;
}

export interface ServicesData {
  /** (RFC 3339) */
  fetched_at: string;
  services: ServiceInfo[];
}

/** One deployed service, as its own /health reports it. */
export interface ServiceInfo {
  configured: boolean;
  environment: string | null;
  error: string | null;
  key: string;
  name: string;
  ok: boolean;
  uptime_s: number | null;
  version: string | null;
}

/** Response for GET /v1/dashboard/status. */
export interface DashboardStatusResponse {
  data: DashboardStatusData;
  message: string;
  status: string;
}

/** Data payload for the dashboard status endpoint. */
export interface DashboardStatusData {
  cron_job_runs: CronJobRunEntry[];
  pipelines: PipelineHealthEntry[];
  quality_failed_checks: QualityCheckEntry[];
  quality_latest: QualityRunEntry | null;
  recent_jobs: PipelineJobInfo[];
  recent_quality_runs: QualityRunEntry[];
}

/** Health status for a single registered pipeline. */
export interface PipelineHealthEntry {
  accepts_date: boolean;
  category: string;
  display_name: string;
  error_streak: number;
  force_on_run: boolean;
  is_running: boolean;
  last_duration_seconds: number | null;
  last_records_processed: number | null;
  /** (RFC 3339) */
  last_run_at: string | null;
  last_status: string | null;
  /** (RFC 3339) */
  last_success_at: string | null;
  name: string;
  trigger_endpoint: string;
}

/** Single failed/errored quality check entry. */
export interface QualityCheckEntry {
  check_name: string;
  duration_ms: number | null;
  failures: number;
  message: string | null;
  severity: string;
  status: string;
}

/** Summary info for a pipeline job. */
export interface PipelineJobInfo {
  completed_at: string | null;
  created_at: string;
  current_pipeline: string | null;
  duration_seconds: number | null;
  job_id: string;
  pipelines_completed: number;
  pipelines_failed: number;
  pipelines_total: number;
  started_at: string | null;
  status: JobStatus;
}

export interface WebsiteResponse {
  data: WebsiteOverview;
  message: string;
  status: string;
}

export interface WebsiteOverview {
  /** False until the backend has made the metrics' tables */
  available: boolean;
  /** Visitors by two-letter country; empty where it isn't known */
  countries: WebsiteCount[];
  /** Oldest first */
  days: WebsiteDay[];
  /** The most used first */
  desks: WebsiteDesk[];
  /** Visitors by device */
  devices: WebsiteCount[];
  /** The most opened first */
  pages: WebsitePage[];
  /** Countries and speeds reach back to here: only the daily totals are kept for good (YYYY-MM-DD) */
  points_since: string;
  /** (YYYY-MM-DD) */
  since: string;
  /** Visitors by what led them here, the most first */
  sources: WebsiteCount[];
  /** How many took each step for the first time, in the order they come */
  steps: WebsiteCount[];
  /** (YYYY-MM-DD) */
  until: string;
  vitals: WebsiteVital[];
  window: "7d" | "30d" | "90d";
}

export interface WebsiteCount {
  count: number;
  name: string;
}

/** One UTC day. A day that nobody came on is there too, with zeros. */
export interface WebsiteDay {
  /** (YYYY-MM-DD) */
  day: string;
  /** Who looked at their league without an account */
  guests: number;
  /** Who used the app signed in, the terminal included */
  users: number;
  views: number;
  /** Everybody who opened a page, signed in or not */
  visitors: number;
}

export interface WebsiteDesk {
  /** cv is the command line */
  desk: string;
  guests: number;
  users: number;
}

export interface WebsitePage {
  /** p75, over the same days */
  cls: number | null;
  /** p75 in ms, over the days since `points_since` */
  lcp: number | null;
  /** Its address, with ?demo on sample data; a draft room's has no number */
  page: string;
  views: number;
}

/**
 * One of the web vitals: what three in four visits since `points_since` were at or under, which is how
 * they are judged.
 */
export interface WebsiteVital {
  computer: number | null;
  measured: number;
  /** In ms, but for cls */
  p75: number | null;
  phone: number | null;
  tablet: number | null;
  vital: "ttfb" | "fcp" | "lcp" | "inp" | "cls";
}

/**
 * Base response model that all API responses should extend. Provides consistent structure across all
 * endpoints.
 */
export interface BaseResponse {
  data?: unknown | null;
  error_code?: string | null;
  message: string;
  status: ApiStatus;
  timestamp?: string | null;
}

/** Response when a job is created (fire-and-forget). */
export interface JobCreatedResponse {
  data: PipelineJobInfo;
  message: string;
  status: ApiStatus;
}

/** Response for triggering all pipelines */
export interface AllPipelinesResponse {
  data?: { [key: string]: PipelineResult } | null;
  message: string;
  status: ApiStatus;
}

/** Response for a single pipeline trigger */
export interface PipelineResponse {
  data?: PipelineResult | null;
  message: string;
  status: ApiStatus;
}

/** POST body of a gofer event run. */
export interface JobEvents {
  events?: JobEvent[];
  /** Left out, it reads as "event". */
  trigger?: "event" | "clock";
}

export interface JobEvent {
  /** (RFC 3339) */
  at?: string | null;
  /** (RFC 3339) */
  due_at?: string | null;
  id: number;
  keys?: { [key: string]: unknown };
  kind: string;
}

/** Response for listing jobs. */
export interface JobListResponse {
  data: PipelineJobInfo[];
  message: string;
  status: ApiStatus;
}

/** Response for job status queries. */
export interface JobStatusResponse {
  data: PipelineJobDetail;
  message: string;
  status: ApiStatus;
}

/** Full details of a pipeline job including results. */
export interface PipelineJobDetail {
  completed_at: string | null;
  created_at: string;
  current_pipeline: string | null;
  duration_seconds: number | null;
  error: string | null;
  job_id: string;
  pipelines_completed: number;
  pipelines_failed: number;
  pipelines_total: number;
  results: { [key: string]: PipelineJobResult };
  started_at: string | null;
  status: JobStatus;
}

/** Result of a single pipeline within a job. */
export interface PipelineJobResult {
  completed_at?: string | null;
  duration_seconds?: number | null;
  error?: string | null;
  message: string;
  pipeline_name: string;
  records_processed?: number | null;
  started_at?: string | null;
  status: string;
}

/** The answer of a live-stats call. */
export interface LiveStatsResponse {
  data: LiveStatsData;
  message: string;
  status: ApiStatus;
}

/** What one call for the live stats did. */
export interface LiveStatsData {
  /** every game of the night is final */
  all_games_complete?: boolean;
  duration_seconds?: number | null;
  games_total?: number;
  /**
   * where the night stands, for the flow that runs it; null before the games start, on a day without
   * any, and when it could not be read
   */
  night?: NightState | null;
  pipeline_name: string;
  /**
   * The games whose plays are to be read now: those in play, and those just over until their plays
   * have been read to the end or the night has settled (its box scores stored for good, 15 minutes
   * after the last final; the night's own run reads what is left). Only named beside a sheet. gofer
   * asks POST /v1/internal/live-plays for them, beside this call's own beat, so a slow read of the
   * plays holds up no stat line. Null when there are none.
   */
  plays_due?: NbaGameId[] | null;
  /**
   * No game is on: no games today, more than 15 minutes before the first tip, or every game final and
   * stored. Nothing was read, and gofer asks every 15 s instead of every 5 until an answer isn't
   * quiet. A run that read box scores, or lost the run lock to one that is reading them, is not quiet.
   */
  quiet?: boolean;
  records_processed?: number;
  /** the night as this run left it; null when nothing ran, or when it could not be read back */
  sheet?: LiveSheet | null;
  /** how the run went, or "skipped" when the route answered without one */
  status: string;
}

/**
 * Where a game night stands, as live stats has it. It is a state and not a change: gofer's clock sends
 * it on until it is taken, and again when it reads differently, and a repeat changes nothing.
 */
export interface NightState {
  /** every game of the night is final and its final box score is stored */
  final: boolean;
  /**
   * when a final box score's lines last went into the game log, which the pricing engine reads (RFC
   * 3339)
   */
  lines_at?: string | null;
  /** which night, an Eastern date (YYYY-MM-DD) */
  night: string;
}

/** The night as a live run left it, or the part of it that changed. */
export interface LiveSheet {
  /** the night, an Eastern date (YYYY-MM-DD) */
  game_date: string;
  games: LiveSheetGame[];
  lines: LiveSheetLine[];
  /** the newest stamp on the sheet: UTC, written without an offset */
  written_at: string | null;
}

/** A game's newest score snapshot (nba.live_game_score_snapshots). */
export interface LiveSheetGame {
  away_score: number;
  away_team: string;
  /** when the snapshot was taken: UTC, written without an offset */
  captured_at: string | null;
  /** time left in the period, an ISO 8601 duration as the NBA writes it (PT07M23.00S) */
  game_clock: string | null;
  game_id: NbaGameId;
  /** 1 scheduled, 2 in play, 3 final */
  game_status: number;
  home_score: number;
  home_team: string;
  period: number | null;
}

/**
 * One player's line in one game as the run left it: the fields of the backend's GET
 * /v1/live/players/today (LivePlayerItem), so a screen can lay it over the answer it holds.
 */
export interface LiveSheetLine {
  ast: number;
  blk: number;
  espn_id: EspnPlayerId | null;
  fg3a: number;
  fg3m: number;
  fga: number;
  fgm: number;
  fpts: number;
  fta: number;
  ftm: number;
  /** time left in the period, an ISO 8601 duration as the NBA writes it (PT07M23.00S) */
  game_clock: string | null;
  /** the night, an Eastern date (YYYY-MM-DD) */
  game_date: string;
  game_id: NbaGameId;
  /** 1 scheduled, 2 in play, 3 final */
  game_status: number;
  /** when the line was written, which every run does: UTC, written without an offset */
  last_updated: string | null;
  min: number;
  period: number | null;
  player_id: NbaPlayerId;
  player_name: string;
  pts: number;
  reb: number;
  stl: number;
  tov: number;
}

export interface DataQualityRunResponse {
  data: DataQualityRunDetail;
  message: string;
  status: ApiStatus;
}

export interface DataQualityRunDetail {
  checks: DataQualityCheckResult[];
  completed_at: string | null;
  duration_seconds: number | null;
  error_message: string | null;
  failed_checks: number;
  passed_checks: number;
  run_id: string;
  started_at: string;
  status: string;
  total_checks: number;
  triggered_by: string | null;
}

export interface DataQualityCheckResult {
  check_name: string;
  details: { [key: string]: unknown } | null;
  duration_ms: number | null;
  failures: number;
  message: string | null;
  severity: string;
  status: string;
}

export interface DataQualityRunListResponse {
  data: DataQualityRunInfo[];
  message: string;
  status: ApiStatus;
}

export interface DataQualityRunInfo {
  completed_at: string | null;
  duration_seconds: number | null;
  error_message: string | null;
  failed_checks: number;
  passed_checks: number;
  run_id: string;
  started_at: string;
  status: string;
  total_checks: number;
  triggered_by: string | null;
}

/** Every type by the name the API gives it. */
export interface components {
  schemas: {
    "AiSpendResponse": AiSpendResponse;
    "AiSpendReport": AiSpendReport;
    "AiSpendApp": AiSpendApp;
    "AiSpendLine": AiSpendLine;
    "AiLine": AiLine;
    "AiSpendRow": AiSpendRow;
    "AiFeature": AiFeature;
    "AiSpendTeam": AiSpendTeam;
    "AiUsageRow": AiUsageRow;
    "AiSpendUser": AiSpendUser;
    "AiUserLine": AiUserLine;
    "AiBillResponse": AiBillResponse;
    "AiBill": AiBill;
    "AiBillDay": AiBillDay;
    "AiBillKey": AiBillKey;
    "AiBillMonth": AiBillMonth;
    "AiBillState": AiBillState;
    "AiCapRequest": AiCapRequest;
    "AiCapLine": AiCapLine;
    "AiCapResponse": AiCapResponse;
    "AiCapData": AiCapData;
    "AvailabilityResponse": AvailabilityResponse;
    "AvailabilityScorecard": AvailabilityScorecard;
    "AvailabilityCall": AvailabilityCall;
    "AvailabilityDay": AvailabilityDay;
    "AvailabilitySummary": AvailabilitySummary;
    "NewsClaimsResponse": NewsClaimsResponse;
    "NewsClaimsScorecard": NewsClaimsScorecard;
    "NewsClaimCall": NewsClaimCall;
    "NewsClaimsSummary": NewsClaimsSummary;
    "NewsClaimAgreementRow": NewsClaimAgreementRow;
    "NewsClaimTally": NewsClaimTally;
    "NewsClaimFloor": NewsClaimFloor;
    "NewsClaimSource": NewsClaimSource;
    "NewsClaimWord": NewsClaimWord;
    "StatusChancesResponse": StatusChancesResponse;
    "StatusChances": StatusChances;
    "StatusChanceRead": StatusChanceRead;
    "StatusChanceCheck": StatusChanceCheck;
    "StatusChance": StatusChance;
    "StatusGroup": StatusGroup;
    "FreshnessResponse": FreshnessResponse;
    "FreshnessData": FreshnessData;
    "TableFreshness": TableFreshness;
    "TableWriter": TableWriter;
    "LatencyResponse": LatencyResponse;
    "LatencyOverview": LatencyOverview;
    "ServiceLatency": ServiceLatency;
    "RouteLatency": RouteLatency;
    "TimedMetric": TimedMetric;
    "LatencyStats": LatencyStats;
    "QuestionsResponse": QuestionsResponse;
    "QuestionsOverview": QuestionsOverview;
    "FailedQuestion": FailedQuestion;
    "Question": Question;
    "QuestionTimes": QuestionTimes;
    "RouteLatencyResponse": RouteLatencyResponse;
    "RouteLatencyDetail": RouteLatencyDetail;
    "LatencyBin": LatencyBin;
    "SlowRequest": SlowRequest;
    "MetricsResponse": MetricsResponse;
    "MetricsOverview": MetricsOverview;
    "MetricAlert": MetricAlert;
    "MetricSummary": MetricSummary;
    "MetricDay": MetricDay;
    "MetricRule": MetricRule;
    "MetricsNowResponse": MetricsNowResponse;
    "MetricsNow": MetricsNow;
    "MetricNow": MetricNow;
    "ServiceUp": ServiceUp;
    "MetricResponse": MetricResponse;
    "MetricDetail": MetricDetail;
    "MetricPoint": MetricPoint;
    "MetricReason": MetricReason;
    "MetricSubject": MetricSubject;
    "ModelScorecardResponse": ModelScorecardResponse;
    "ModelScorecard": ModelScorecard;
    "ModelAgainstAverage": ModelAgainstAverage;
    "ModelNight": ModelNight;
    "ModelChance": ModelChance;
    "ModelChanceBin": ModelChanceBin;
    "ModelFinding": ModelFinding;
    "ModelGroup": ModelGroup;
    "ModelMeasure": ModelMeasure;
    "ModelIdeasResponse": ModelIdeasResponse;
    "ModelIdeas": ModelIdeas;
    "ModelIdeaEarlier": ModelIdeaEarlier;
    "ModelIdea": ModelIdea;
    "ModelIdeaRun": ModelIdeaRun;
    "ModelIdeaMark": ModelIdeaMark;
    "ModelIdeaGroup": ModelIdeaGroup;
    "ApiStatus": ApiStatus;
    "LineSeasonResponse": LineSeasonResponse;
    "LineSeason": LineSeason;
    "LineNight": LineNight;
    "LineSteps": LineSteps;
    "LineName": LineName;
    "LineStep": LineStep;
    "LineIdea": LineIdea;
    "LineNightResponse": LineNightResponse;
    "LineNightDetail": LineNightDetail;
    "LinePlayer": LinePlayer;
    "LinePlayerResponse": LinePlayerResponse;
    "LinePlayerDetail": LinePlayerDetail;
    "LinePlayerNight": LinePlayerNight;
    "ModelNightResponse": ModelNightResponse;
    "ModelNightDetail": ModelNightDetail;
    "ModelNightPlayer": ModelNightPlayer;
    "ModelPrice": ModelPrice;
    "ModelVersionsResponse": ModelVersionsResponse;
    "ModelVersions": ModelVersions;
    "ModelVersionEntry": ModelVersionEntry;
    "ModelVersionMoved": ModelVersionMoved;
    "ModelVersionTrial": ModelVersionTrial;
    "PipelineRunsResponse": PipelineRunsResponse;
    "PipelineRunsData": PipelineRunsData;
    "PipelineInfo": PipelineInfo;
    "PipelineRunEntry": PipelineRunEntry;
    "RunsSummary": RunsSummary;
    "ProjectionsResponse": ProjectionsResponse;
    "ProjectionsData": ProjectionsData;
    "StandardLeague": StandardLeague;
    "ProjectionRow": ProjectionRow;
    "AdjustmentEntry": AdjustmentEntry;
    "EvidenceItem": EvidenceItem;
    "NoteStanding": NoteStanding;
    "ProjectionLine": ProjectionLine;
    "StandardRanks": StandardRanks;
    "AnalystDigestResponse": AnalystDigestResponse;
    "AnalystDigest": AnalystDigest;
    "DigestMove": DigestMove;
    "DigestSide": DigestSide;
    "DigestRead": DigestRead;
    "DigestReason": DigestReason;
    "DigestSpend": DigestSpend;
    "NotePreviewRequest": NotePreviewRequest;
    "NoteChange": NoteChange;
    "NotePreviewResponse": NotePreviewResponse;
    "NotePreview": NotePreview;
    "LiveSide": LiveSide;
    "LiveStretch": LiveStretch;
    "PreviewRequest": PreviewRequest;
    "AdjustmentChange": AdjustmentChange;
    "PreviewResponse": PreviewResponse;
    "ProjectionPreview": ProjectionPreview;
    "PreviewSide": PreviewSide;
    "AdjustmentSave": AdjustmentSave;
    "AdjustmentSavedResponse": AdjustmentSavedResponse;
    "AdjustmentSaved": AdjustmentSaved;
    "PipelineResult": PipelineResult;
    "AdjustmentHistoryResponse": AdjustmentHistoryResponse;
    "AdjustmentHistory": AdjustmentHistory;
    "PlayerNewsResponse": PlayerNewsResponse;
    "PlayerNews": PlayerNews;
    "NoteSave": NoteSave;
    "NoteSavedResponse": NoteSavedResponse;
    "NoteSaved": NoteSaved;
    "QualityOverviewResponse": QualityOverviewResponse;
    "QualityOverviewData": QualityOverviewData;
    "QualityCheckRow": QualityCheckRow;
    "QualityRunEntry": QualityRunEntry;
    "QualityRunDetailResponse": QualityRunDetailResponse;
    "QualityRunDetailData": QualityRunDetailData;
    "QualityCheckOutcome": QualityCheckOutcome;
    "QualityCheckInfo": QualityCheckInfo;
    "SchedulerRunsResponse": SchedulerRunsResponse;
    "SchedulerRunsData": SchedulerRunsData;
    "SchedulerBucket": SchedulerBucket;
    "CronJobRunEntry": CronJobRunEntry;
    "ServicesResponse": ServicesResponse;
    "ServicesData": ServicesData;
    "ServiceInfo": ServiceInfo;
    "DashboardStatusResponse": DashboardStatusResponse;
    "DashboardStatusData": DashboardStatusData;
    "PipelineHealthEntry": PipelineHealthEntry;
    "QualityCheckEntry": QualityCheckEntry;
    "PipelineJobInfo": PipelineJobInfo;
    "JobStatus": JobStatus;
    "WebsiteResponse": WebsiteResponse;
    "WebsiteOverview": WebsiteOverview;
    "WebsiteCount": WebsiteCount;
    "WebsiteDay": WebsiteDay;
    "WebsiteDesk": WebsiteDesk;
    "WebsitePage": WebsitePage;
    "WebsiteVital": WebsiteVital;
    "BaseResponse": BaseResponse;
    "JobCreatedResponse": JobCreatedResponse;
    "AllPipelinesResponse": AllPipelinesResponse;
    "PipelineResponse": PipelineResponse;
    "JobEvents": JobEvents;
    "JobEvent": JobEvent;
    "JobListResponse": JobListResponse;
    "JobStatusResponse": JobStatusResponse;
    "PipelineJobDetail": PipelineJobDetail;
    "PipelineJobResult": PipelineJobResult;
    "LiveStatsResponse": LiveStatsResponse;
    "LiveStatsData": LiveStatsData;
    "NightState": NightState;
    "NbaGameId": NbaGameId;
    "LiveSheet": LiveSheet;
    "LiveSheetGame": LiveSheetGame;
    "LiveSheetLine": LiveSheetLine;
    "EspnPlayerId": EspnPlayerId;
    "NbaPlayerId": NbaPlayerId;
    "DataQualityRunResponse": DataQualityRunResponse;
    "DataQualityRunDetail": DataQualityRunDetail;
    "DataQualityCheckResult": DataQualityCheckResult;
    "DataQualityRunListResponse": DataQualityRunListResponse;
    "DataQualityRunInfo": DataQualityRunInfo;
  };
}

/** Every route by its method and path: what may follow the ?, the body it takes and what it answers. */
export interface routes {
  "GET /health": {
    query: undefined;
    takes: undefined;
    answers: unknown;
  };
  "GET /ping": {
    query: undefined;
    takes: undefined;
    answers: unknown;
  };
  /**
   * This month's spend on each line (Dime's desk, its check-ins, the analyst) against its cap and
   * against the whole app's, the ledger over the window by day, feature, user and team, what each
   * call's record says it used (model and tokens), and every user with spend or a cap.
   */
  "GET /v1/dashboard/ai-spend": {
    query: {
      /** How many UTC days back, today included. Left out, it reads as 30. */
      days?: number;
    };
    takes: undefined;
    answers: AiSpendResponse;
  };
  /**
   * The bill check: what Anthropic bills the organization, last month and this one by UTC day and by
   * API key, beside the ledger. The backend reads Anthropic with its Admin API key; `state` says why
   * when it couldn't (no key, a refused key).
   */
  "GET /v1/dashboard/ai-spend/bill": {
    query: undefined;
    takes: undefined;
    answers: AiBillResponse;
  };
  /**
   * Set a line's monthly cap, the whole app's (`line` app), or one user's on the desk or autopilot
   * line, from the next turn, check-in or read on. `monthly_usd` null clears it, and the backend's
   * default applies again. `author` is the name typed on the page.
   */
  "PUT /v1/dashboard/ai-spend/caps": {
    query: undefined;
    takes: AiCapRequest;
    answers: AiCapResponse;
  };
  /**
   * Each scratch on the covered dates: whether our verdict or ESPN fantasy said out first, and by how
   * many minutes; every player out at his tip who was active in the box score; and the summary the
   * dark-week gate is read from.
   */
  "GET /v1/dashboard/availability": {
    query: {
      /** Game dates to score, today's included. Left out, it reads as 7. */
      days?: number;
    };
    takes: undefined;
    answers: AvailabilityResponse;
  };
  /**
   * The shadow news reader, graded: each stored reading of a news item about a player's next game,
   * with what our own text reader made of the same words, whether he played, and when the NBA's injury
   * report first said the same. Read by no verdict; this is what its floors are set from.
   */
  "GET /v1/dashboard/availability/news-claims": {
    query: {
      /** Game dates to score, today's included. Left out, it reads as 7. */
      days?: number;
    };
    takes: undefined;
    answers: NewsClaimsResponse;
  };
  /**
   * For each injury status, at 10 AM ET and at the tip: how many graded players had it, how many of
   * them played, the fitted chance, and the fixed table's cap; then both tables scored on the later
   * third of the dates after a fit on the earlier two thirds. Shadow: no price reads it.
   */
  "GET /v1/dashboard/availability/status-chances": {
    query: {
      /** Game dates to fit on, today's included. Left out, it reads as 60. */
      days?: number;
    };
    takes: undefined;
    answers: StatusChancesResponse;
  };
  /**
   * What date each pipeline's table runs through and when it was last written, judged against the
   * season calendar and the last settled game date. Its own route, so its per-table queries never slow
   * the 30 s status poll.
   */
  "GET /v1/dashboard/freshness": {
    query: undefined;
    takes: undefined;
    answers: FreshnessResponse;
  };
  /**
   * Every route that answered in the window: its request count, 5xx count, p50/p95/p99, and the mean
   * request split into where the time went. Routes are ordered by the time they cost the service
   * (requests × mean). Of all services at once, each one's own numbers too, and what else they time.
   */
  "GET /v1/dashboard/latency": {
    query: {
      /** How far back: 1h, 24h, 7d or 30d. Left out, it reads as "24h". */
      window?: "1h" | "24h" | "7d" | "30d";
      /** The service whose requests they are, or `all` of theirs. Left out, it reads as "all". */
      service?: string;
    };
    takes: undefined;
    answers: LatencyResponse;
  };
  /**
   * What the backend asks the features service over the window: for each question how often it was
   * answered, failed or wasn't asked at all, how long the answers took with and without the way there
   * and back, and the newest failures.
   */
  "GET /v1/dashboard/latency/questions": {
    query: {
      /** How far back: 1h, 24h, 7d or 30d. Left out, it reads as "24h". */
      window?: "1h" | "24h" | "7d" | "30d";
    };
    takes: undefined;
    answers: QuestionsResponse;
  };
  /**
   * One route over the window: its summary, its p50/p95 and mean split per slice of the window (empty
   * slices included), and its slowest requests, each with its own split and, when Railway has it, its
   * trace id.
   */
  "GET /v1/dashboard/latency/route": {
    query: {
      /** The route's path template, as the table shows it */
      route: string;
      /** Left out, it reads as "GET". */
      method?: string;
      /** How far back: 1h, 24h, 7d or 30d. Left out, it reads as "24h". */
      window?: "1h" | "24h" | "7d" | "30d";
      /** The service whose route it is. Left out, it reads as "backend". */
      service?: string;
    };
    takes: undefined;
    answers: RouteLatencyResponse;
  };
  /**
   * Every metric that a service has declared: how many of its points were ok, refused and failed, by
   * day, and its p50 and p95; and the alerts that are open or were closed in the window.
   */
  "GET /v1/dashboard/metrics": {
    query: {
      /** How far back: 7d, 30d or 90d, in UTC days with today's. Left out, it reads as "30d". */
      window?: "7d" | "30d" | "90d";
    };
    takes: undefined;
    answers: MetricsResponse;
  };
  /**
   * The last 24 hours of every service: its last answer to whoever asks whether it is up, what it
   * measured, with an hour's points and failures beside each other, and the alerts that are open.
   */
  "GET /v1/dashboard/metrics/now": {
    query: undefined;
    takes: undefined;
    answers: MetricsNowResponse;
  };
  /**
   * One metric over the window: its days (empty ones included), each of its subjects, the reasons its
   * points were refused or failed, its alerts, and its latest points.
   */
  "GET /v1/dashboard/metrics/one": {
    query: {
      service: string;
      name: string;
      /** How far back: 7d, 30d or 90d, in UTC days with today's. Left out, it reads as "30d". */
      window?: "7d" | "30d" | "90d";
      /** Only the latest points that ended this way */
      outcome?: "ok" | "refused" | "failed";
    };
    takes: undefined;
    answers: MetricResponse;
  };
  /**
   * How far off the model's lines were (points, minutes, every stat), whether they ran high or low and
   * by how much more than luck, how often players given each chance to play did, the same for each
   * group of players, and what has been wrong for long enough to call out.
   */
  "GET /v1/dashboard/model": {
    query: {
      /** Days through the newest scored night. Omit for the whole season. */
      days?: number;
      /** How many days before each night its lines were stored: 0, 7 or 28 */
      ahead?: number;
    };
    takes: undefined;
    answers: ModelScorecardResponse;
  };
  /**
   * What has been tried on the model: every idea with its runs over past seasons, each held to the
   * live model on the one scoreboard, and what was measured before there was one. The engine keeps the
   * list, so when it can't be asked the answer is 503.
   */
  "GET /v1/dashboard/model/ideas": {
    query: undefined;
    takes: undefined;
    answers: ModelIdeasResponse;
  };
  /**
   * Every scored night of the season: what the model projected of those who played and what they did,
   * summed for each stat, what the projections were after each step of the model, and what changed in
   * it and when.
   */
  "GET /v1/dashboard/model/lines": {
    query: undefined;
    takes: undefined;
    answers: LineSeasonResponse;
  };
  /** Every player of one night: his projected line, what he did, and the steps between. */
  "GET /v1/dashboard/model/lines/nights/{game_date}": {
    query: undefined;
    takes: undefined;
    answers: LineNightResponse;
  };
  /** One player's season: his projected line and what he did, every night his team played. */
  "GET /v1/dashboard/model/lines/players/{player_id}": {
    query: undefined;
    takes: undefined;
    answers: LinePlayerResponse;
  };
  /** Every player of one night: what that morning's row said of him, and what he did. */
  "GET /v1/dashboard/model/nights/{game_date}": {
    query: undefined;
    takes: undefined;
    answers: ModelNightResponse;
  };
  /**
   * The model's numbers fitted again on past seasons: every refit stored, how it did against the
   * version that was in force, what it moved, and which one the engine prices from. A refit counts
   * only for the file the engine carries, so when it can't be asked for that the answer is 503.
   */
  "GET /v1/dashboard/model/versions": {
    query: undefined;
    takes: undefined;
    answers: ModelVersionsResponse;
  };
  /**
   * Have the pricing engine price from a version. 409 for one that did not pass on past seasons, one
   * of an older model, or the one in force.
   */
  "POST /v1/dashboard/model/versions/{version_id}/adopt": {
    query: undefined;
    takes: undefined;
    answers: ModelVersionsResponse;
  };
  /**
   * Go back from the version in force to the one adopted before it, or to the file the engine carries.
   * 409 when it is not the one in force.
   */
  "POST /v1/dashboard/model/versions/{version_id}/drop": {
    query: undefined;
    takes: undefined;
    answers: ModelVersionsResponse;
  };
  /**
   * One pipeline's page: what the registry says about it (trigger, cron job, gates, dependencies) and
   * its newest runs with a summary over that window.
   */
  "GET /v1/dashboard/pipelines/{name}/runs": {
    query: {
      /** Newest runs to return. Left out, it reads as 50. */
      limit?: number;
    };
    takes: undefined;
    answers: PipelineRunsResponse;
  };
  /**
   * Every projected player with the four lines side by side — statistical, ESPN, blend, final — his
   * live adjustment, and where the final line ranks in the standard league next to ESPN's own ranks.
   * The pricing engine works the lines out from the same inputs cv-projection reads, so the page
   * reflects an adjustment the moment it is saved; `unpublished` says how many of them the published
   * snapshot has not caught up with. When the engine can't be asked the answer is 503.
   */
  "GET /v1/dashboard/projections": {
    query: undefined;
    takes: undefined;
    answers: ProjectionsResponse;
  };
  /**
   * The analyst's morning: every read with why the screen picked the player, what the read came to,
   * the note it left with the stored items it rests on, and what it says against a note written by
   * hand. Beside each, the player without the analyst's notes (`plain`) and with them applied
   * (`noted`). `in_shadow` says which of the two everybody saw that morning: the plain one in shadow,
   * the noted one once the analyst is live; the other is the second projection and boards, which
   * nothing else reads. `moved` is the widest moves between the two points boards that morning, and
   * `spend` the month's bill for reads from the backend's ledger. To overrule a read, save a note of
   * your own: a note written by hand is the one applied wherever a player has both.
   */
  "GET /v1/dashboard/projections/analyst": {
    query: {
      /** The morning to show. Omit for the newest with reads. (YYYY-MM-DD) */
      day?: string;
    };
    takes: undefined;
    answers: AnalystDigestResponse;
  };
  /**
   * One player's live projection this morning as it stands, and as it would be under the season note
   * in the body (or with none at all): the line in a game he plays, the games he is expected to play
   * from here, and the stretches of the calendar the two are averaged over. Nothing is written. The
   * pricing engine works both out from what is stored now. When it can't be asked the answer is 503:
   * there is no other model to price a note with. It prices the line, not a rank: the board's rank is
   * worked out by the backend on its next read, under its own league.
   */
  "POST /v1/dashboard/projections/note/preview": {
    query: undefined;
    takes: NotePreviewRequest;
    answers: NotePreviewResponse;
  };
  /**
   * One player's final line and standard ranks as they stand, and as they would be under the
   * adjustment in the body (or with none at all). Nothing is written. The whole pool is re-valued,
   * because a rank is a place among everybody. The pricing engine works both lines out. When it can't
   * be asked the answer is 503: there is no other model to try an adjustment on.
   */
  "POST /v1/dashboard/projections/preview": {
    query: undefined;
    takes: PreviewRequest;
    answers: PreviewResponse;
  };
  /**
   * Make the body the player's live adjustment for the season. The previous version is kept and marked
   * superseded. Then republish the projection.
   */
  "PUT /v1/dashboard/projections/{player_id}/adjustment": {
    query: undefined;
    takes: AdjustmentSave;
    answers: AdjustmentSavedResponse;
  };
  /**
   * Withdraw the player's live adjustment without a replacement (the row is kept, marked retired),
   * then republish the projection.
   */
  "DELETE /v1/dashboard/projections/{player_id}/adjustment": {
    query: undefined;
    takes: undefined;
    answers: AdjustmentSavedResponse;
  };
  /**
   * Every version of the player's adjustment this season, newest first: the live one, the ones it
   * superseded, and any that were retired.
   */
  "GET /v1/dashboard/projections/{player_id}/adjustments": {
    query: undefined;
    takes: undefined;
    answers: AdjustmentHistoryResponse;
  };
  /**
   * The player's stored news of the last three weeks, newest first: the items a season note can cite
   * as its evidence.
   */
  "GET /v1/dashboard/projections/{player_id}/news": {
    query: undefined;
    takes: undefined;
    answers: PlayerNewsResponse;
  };
  /**
   * Make the body the player's live season note. His previous note is kept and marked superseded; his
   * preseason adjustment is not touched. Then rebuild the day's live projection. The note is read
   * again on its review date (two weeks on when the body does not say): past that day it is no longer
   * applied.
   */
  "PUT /v1/dashboard/projections/{player_id}/note": {
    query: undefined;
    takes: NoteSave;
    answers: NoteSavedResponse;
  };
  /**
   * Withdraw the player's live season note without a replacement (the row is kept, marked retired),
   * then rebuild the day's live projection.
   */
  "DELETE /v1/dashboard/projections/{player_id}/note": {
    query: undefined;
    takes: undefined;
    answers: NoteSavedResponse;
  };
  /**
   * The quality page: every check as it is defined (what it asserts, the table and pipelines it
   * guards, its SQL) with its result in each of the newest runs, so a failure can be read as "new
   * tonight" or "failing for a week".
   */
  "GET /v1/dashboard/quality": {
    query: {
      /** Newest runs to return. Left out, it reads as 20. */
      limit?: number;
    };
    takes: undefined;
    answers: QualityOverviewResponse;
  };
  /** One run: every check's outcome, not only the failures, each with its definition. */
  "GET /v1/dashboard/quality/runs/{run_id}": {
    query: undefined;
    takes: undefined;
    answers: QualityRunDetailResponse;
  };
  /**
   * gofer's job runs over a longer window than the status payload's six hours, for the Data page's
   * range selector. Newest first, without the response bodies. Up to 6 hours: every run, and
   * `truncated` says the window held more than the cap. Past that (the selector's 24 hours, 3 and 7
   * days): `buckets` counts every run per job and column of the timeline, and `runs` carries only the
   * ones a mark can open (each column's newest run, and its newest few that failed or were retried).
   */
  "GET /v1/dashboard/scheduler": {
    query: {
      /** How far back to look, in hours (up to a week). Left out, it reads as 24. */
      hours?: number;
    };
    takes: undefined;
    answers: SchedulerRunsResponse;
  };
  /**
   * The running version of each deployed service, for the dashboard's service cards: this process from
   * its own settings, the backend from its /health over Railway's private network. Replaces the
   * Deployments section, which read a nightly `deploy` cron job that no longer exists.
   */
  "GET /v1/dashboard/services": {
    query: undefined;
    takes: undefined;
    answers: ServicesResponse;
  };
  /**
   * Return pipeline health summary and recent job history. For each registered pipeline: last run
   * time, status, duration, records processed, last success, current running state, and consecutive
   * error streak. Also returns the last 10 background jobs from the in-memory job manager.
   */
  "GET /v1/dashboard/status": {
    query: undefined;
    takes: undefined;
    answers: DashboardStatusResponse;
  };
  /**
   * How many people opened the website on each day, where they came from, what they opened, how fast
   * it was for them (p75 of each web vital), who used the app and which desks, and how many took each
   * step to a first move.
   */
  "GET /v1/dashboard/website": {
    query: {
      /** How far back: 7d, 30d or 90d, in UTC days with today's. Left out, it reads as "30d". */
      window?: "7d" | "30d" | "90d";
    };
    takes: undefined;
    answers: WebsiteResponse;
  };
  /**
   * Have the pricing engine read its tables again. The answer says it was asked, not that it is done:
   * it prices within a few seconds.
   */
  "POST /v1/internal/engine/reprice": {
    query: undefined;
    takes: undefined;
    answers: BaseResponse;
  };
  /** List all available pipelines. Returns pipeline names, descriptions, and target tables. */
  "GET /v1/internal/pipelines/": {
    query: undefined;
    takes: undefined;
    answers: { [key: string]: unknown };
  };
  /**
   * Trigger all non-SCHEDULED pipelines in the background (fire-and-forget). Returns immediately with
   * a job ID. Use GET /jobs/{job_id} to check status. Intended for backfills and manual use —
   * production runs use the category endpoints (/pre-game, /post-game, /live-stats) instead. Pass
   * ?date=YYYY-MM-DD to backfill all pipelines for a specific date.
   */
  "POST /v1/internal/pipelines/all": {
    query: {
      /** Override game date (YYYY-MM-DD) for all pipelines. Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: JobCreatedResponse;
  };
  /**
   * Trigger all non-SCHEDULED pipelines synchronously (blocks until complete). WARNING: This can take
   * several minutes. Use POST /all for fire-and-forget. Only use this endpoint if you need the results
   * immediately and can wait. Pass ?date=YYYY-MM-DD to backfill all pipelines for a specific date.
   */
  "POST /v1/internal/pipelines/all/sync": {
    query: {
      /** Override game date (YYYY-MM-DD) for all pipelines. Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: AllPipelinesResponse;
  };
  /**
   * Trigger the analyst's morning run (the Live rankings plan, steps 4 and 5). A fixed screen picks
   * the players whose stored news might say something a box score cannot; each gets one read from the
   * backend's analyst, whose proposal is checked here (it must cite a stored item and stay inside its
   * bounds) before it becomes a note in nba.projection_adjustments' `analyst` scope. Every read is
   * logged in nba.analyst_reads. Then the morning's projection is built again with those notes applied
   * and the backend's two boards are built on it. Live (`ANALYST_LIVE`, the default), they replace the
   * day's own (`cv_live`, `cv`), and the same morning without the notes is kept beside them
   * (`cv_live_shadow`, boards `cv_plain`). In shadow they are the pair kept beside (`cv_live_shadow`,
   * boards `cv_shadow`) and nothing a user sees reads any of it. gofer's 'analyst' job calls it with
   * `if_due` on each `boards.stored` event (a write to nba.daily_rankings, migration 0067) and on two
   * clock ticks after the morning build, which start a run again after a failed one: it starts only
   * once the day's projection and boards are stored, no run is going and none has succeeded today, and
   * otherwise answers skipped with the reason (no run row). Without `if_due` it is the same run on
   * demand, and a run on demand is never a second bill: a player whose facts are the ones his last
   * completed read saw is not read again. The run takes minutes, so the route answers at once unless
   * `wait` is set; the reads show in the projections editor's digest as they finish.
   */
  "POST /v1/internal/pipelines/analyst": {
    query: {
      /** Answer with the run's result instead of starting it in the background (it takes minutes). */
      wait?: boolean;
      /**
       * Start it only when it is due: today's projection and boards stored, no run going and none
       * succeeded today (gofer's 'analyst' job).
       */
      if_due?: boolean;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the availability pipeline: the NBA's injury report, ESPN's injury list, ESPN fantasy's
   * injury statuses and pre-tip box scores into nba.availability_reports, resolved into one verdict
   * per player and game date in nba.player_availability. Called every 2 minutes by the 'availability'
   * cron job. Decides from the clock and the date's nba.games which sources are due (one query, no run
   * row when none is) and polls only those; the rules are `due_sources` in pipelines/availability.py.
   */
  "POST /v1/internal/pipelines/availability": {
    query: {
      /** Poll every source now, due or not (the dashboard's Run button). */
      force?: boolean;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the cumulative player stats pipeline. Updates season totals and rankings for players who
   * played on the given date. Runs on its own, outside the post-game batch: it does not wait for the
   * night's game log, and a success here after the post-game window opens counts as the night's run,
   * so the batch will not run it again. Pass ?date=YYYY-MM-DD to backfill a specific date.
   */
  "POST /v1/internal/pipelines/cumulative-player-stats": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the cv-projection pipeline. Builds Court Vision's projection — three seasons of history,
   * ESPN's line, the curated adjustments — into nba.player_projections with source 'cv'. It has no
   * cron job of its own: the preseason-market trigger runs it daily as the last link of its chain, and
   * the projections editor runs it after an adjustment is saved.
   */
  "POST /v1/internal/pipelines/cv-projection": {
    query: {
      /** Override snapshot date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
      /** Run outside the Aug 15 - Oct 31 preseason window. */
      force?: boolean;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the daily actions pipeline (the Daily actions row's Act level). Asks the backend to make
   * each Act team's IR moves and fill its open roster spots with the day's best free agents, never a
   * drop, and emails what was made. Self-gates: does nothing on a day without games or after the first
   * tip. Safe to call frequently (every 15 min); the day's log row settles each team once, and a
   * failed run is retried by the next call.
   */
  "POST /v1/internal/pipelines/daily-actions": {
    query: undefined;
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the daily matchup scores pipeline. Fetches current matchup scores for all saved teams and
   * records daily snapshots for visualization. Pass ?date=YYYY-MM-DD to backfill a specific date.
   * Direct trigger: the ESPN batch gate lives in the post-game endpoint, which is what production
   * calls. A `?watch=true` loop mode used to duplicate that gate here for a gofer job that was never
   * registered; it referenced an `ApiStatus` member that does not exist, so it would have raised on
   * its first real request. Removed rather than fixed — one gate is the point.
   */
  "POST /v1/internal/pipelines/daily-matchup-scores": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the daily player stats pipeline. Fetches game stats from NBA API and ESPN ownership data,
   * then inserts into nba.player_game_stats table. Pass ?date=YYYY-MM-DD to backfill a specific date.
   */
  "POST /v1/internal/pipelines/daily-player-stats": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the morning's rankings: the live-projection pipeline (every player's line for each game
   * left), then the daily-rankings pipeline: Court Vision's two standard boards (points and 9-cat,
   * from the backend, which reads that projection) and ESPN's ranks that morning, into
   * nba.daily_rankings. gofer's 'daily-rankings' job calls it at 03:15 ET, once the backend's day has
   * turned (DAILY_RANKINGS_AT_ET), and when `daily_rankings.due {dates}` comes due. Gates on the
   * calendar and on the day (no run row): outside the regular season there is nothing to store, and
   * once today's boards and ESPN's ranks are both in there is nothing to do. A call before last
   * night's box scores have landed, or while the batch that writes them is not done, fails as waiting
   * and sets the boards due at 10 AM ET; the post-game batch that stores them sets them due at once
   * over that. Any other failure, or a wait once the night's box scores are in, is due again sooner
   * (_daily_rankings_again). The boards wait for the projection through the early morning: a tick
   * whose projection was not built (it is waiting, or it failed) stores no boards, and answers with
   * the projection's result. From 10 AM ET they are stored on what there is: the backend reads the
   * newest projection it has and, with none in the last days, the blend it used before, and the
   * board's `model` says which. A projection run that was skipped because another one holds its lock
   * (a note saved in the editor, the dashboard's Run button, a request retried while the first is
   * still going) is still building today's projection, so no boards are built on this tick, forced or
   * not: they would read yesterday's projection and, kept for the day, never see today's. They are due
   * again five minutes later. `force` skips both gates and those waits, and replaces today's rows.
   * Between midnight and 3 AM ET the backend's day is still yesterday, and a run then, forced or not,
   * stores nothing: yesterday morning's projection and boards are never replaced by ones that have
   * seen last night's games. Once the boards are stored, the model-score pipeline is started in the
   * background: how the stored lines did on the nights since. Then what those nights call for, a refit
   * of the model or a refit's trial, on the mornings they call for one (services/model_tuning.py).
   * Nothing waits for either, and the next morning's run makes up for one that failed.
   */
  "POST /v1/internal/pipelines/daily-rankings": {
    query: {
      /** Rebuild today's projection and boards even when they are stored (the dashboard's Run button). */
      force?: boolean;
    };
    takes?: JobEvents | null;
    answers: PipelineResponse;
  };
  /**
   * Trigger nightly production deploys via GitHub repository_dispatch. Sends a `nightly-deploy` event
   * to both the backend and data-platform GitHub repos, which fires their deploy workflows (railway up
   * + smoke tests). Called by gofer daily at 2AM CST and available for manual dashboard triggers. When
   * source=manual the endpoint self-records to cron_job_runs so the result appears in the scheduler
   * timeline and deployments section immediately. Gofer triggered runs are recorded by gofer's
   * reporter instead. Any dispatch failing answers **502** `{status: "error", data: outcomes}`.
   * Requires: GITHUB_DEPLOY_TOKEN — GitHub PAT with repo + workflow scopes BACKEND_GITHUB_REPO — e.g.
   * "username/backend" DATA_PLATFORM_GITHUB_REPO — e.g. "username/data-platform"
   */
  "POST /v1/internal/pipelines/deploy": {
    query: {
      /** 'manual' when triggered from dashboard */
      source?: string;
      /** 'backend' or 'data_platform'; omit to deploy both */
      service?: string;
    };
    takes: undefined;
    answers: { [key: string]: unknown };
  };
  /**
   * Trigger the game-history pipeline. Writes whole seasons of games and box scores into nba.games and
   * nba.player_game_stats, one PlayerGameLogs call per season and season type. The history load passes
   * the seasons wanted; a re-run updates rows in place.
   */
  "POST /v1/internal/pipelines/game-history": {
    query: {
      /**
       * Seasons to load, e.g. `seasons=2012-13&seasons=2013-14`. Omit for this season's postseason (a
       * no-op outside it). Left out, it reads as [].
       */
      seasons?: string[];
      /**
       * Any of `regular`, `play_in`, `playoffs`. Omit for all three (with `seasons`). Left out, it
       * reads as [].
       */
      season_types?: string[];
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the game plays pipeline: every play of the night's games once more, for what the NBA has
   * corrected since they ended, and of any earlier game of the season whose plays are missing or stop
   * short (pipelines/game_plays.py). Part of the post-game batch; while a game is on, its plays are
   * read by POST /v1/internal/live-plays instead. Pass ?date=YYYY-MM-DD to settle a specific night,
   * and the season up to it.
   */
  "POST /v1/internal/pipelines/game-plays": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the game schedule pipeline. Fetches NBA game schedule and results and upserts to
   * nba.games. Pass ?date=YYYY-MM-DD to backfill a specific date.
   */
  "POST /v1/internal/pipelines/game-schedule": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the game start times pipeline. Loads the NBA schedule feed for settings.nba_season and
   * upserts every regular-season game's tip-off time to nba.games. Used by the pre-game, post-game and
   * live gates. Fired weekly by gofer's "schedule-sync" job with ?source=cdn.
   */
  "POST /v1/internal/pipelines/game-start-times": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
      /**
       * Schedule feed source: 'cdn' fetches cdn.nba.com (falls back to the static file), 'static'
       * reads static/schedule_raw{YYYY}-{YYYY+1}.json. Left out, it reads as "cdn".
       */
      source?: "cdn" | "static";
      /** Also upsert preseason games. Only honoured with DEVELOPMENT_MODE=true. */
      include_preseason?: boolean;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the injury-report-history pipeline. Stores the NBA's 5:30 PM ET injury report of every day
   * a season's teams played, and of the day before, in nba.injury_reports and nba.injury_report_lines:
   * what a replay of the pricing model reads to know who was listed as what. Manual: once for the
   * history (some ten minutes for every season; a run that stopped is finished by the next), then once
   * after each season. Days stored already are not read again.
   */
  "POST /v1/internal/pipelines/injury-report-history": {
    query: {
      /**
       * Seasons to load, e.g. `seasons=2023-24&seasons=2024-25`. Omit for every season since 2019-20.
       * Left out, it reads as [].
       */
      seasons?: string[];
      /** Read the days that are stored already again */
      force?: boolean;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /** List recent pipeline jobs. Returns most recent jobs first. */
  "GET /v1/internal/pipelines/jobs": {
    query: {
      /** Max jobs to return. Left out, it reads as 10. */
      limit?: number;
    };
    takes: undefined;
    answers: JobListResponse;
  };
  /**
   * Get the status of a pipeline job. Returns current status, progress, and results for completed
   * pipelines.
   */
  "GET /v1/internal/pipelines/jobs/{job_id}": {
    query: undefined;
    takes: undefined;
    answers: JobStatusResponse;
  };
  /**
   * Trigger the lineup alerts pipeline. Asks the backend for each opted-in team's fill plan and emails
   * it (or, for auto-lineup users, emails what the backend applied to ESPN). Self-gates based on game
   * start times - if no games are within the notification window, returns immediately. Safe to call
   * frequently (every 15 min); deduplication prevents repeat notifications.
   */
  "POST /v1/internal/pipelines/lineup-alerts": {
    query: undefined;
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the lineup snapshots pipeline. Captures every ESPN team's lineup for each finished scoring
   * period (usr.lineup_snapshots). Production reaches it through the post-game batch, where it waits
   * for daily_matchup_scores (whose ESPN gate is what waits for ESPN's nightly flip); this direct
   * trigger skips that dependency. Pass ?date=YYYY-MM-DD to re-capture one day — the stored rows are
   * replaced and any difference is logged as `lineup_snapshot_drift`.
   */
  "POST /v1/internal/pipelines/lineup-snapshots": {
    query: {
      /**
       * Capture exactly this NBA date's ESPN day for every league, replacing what is stored
       * (YYYY-MM-DD). Omit for the nightly catch-up. (YYYY-MM-DD)
       */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the live-projection pipeline: every player's line for each game his team has left, as of
   * this morning, into nba.player_projections under source `cv_live`. It has no cron job of its own:
   * the daily-rankings trigger runs it first every morning of the season, so the day's boards are
   * built on it. This route is the same run on demand. The day's projection is kept once stored and
   * the run waits for last night's box scores; `force` skips both and replaces today's rows.
   */
  "POST /v1/internal/pipelines/live-projection": {
    query: {
      /** Rebuild today's projection even when it is stored (the dashboard's Run button). */
      force?: boolean;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Read the live box scores into nba.live_player_stats, and answer with the night as the run left it.
   * Called every 5 seconds by gofer's live-stats job while a game is on. Self-gates against the game
   * schedule: returns at once, without a run, if no games are scheduled today, if it is more than 15
   * minutes before tip-off, or once every game is final and stored. Those answers say `quiet`, and
   * gofer then asks every 15 seconds until one isn't. After a run the answer carries the night's
   * `sheet` (services/live_sheet.py), which gofer hands to the live wire for the open screens, and
   * names the games whose plays are due (`plays_due`), which gofer then asks for on their own. It also
   * says where the night stands (`night`), once the games start and until the next day: gofer hands
   * that to the night's durable flow, whose post-game work starts when every game is final and stored.
   * The answer is part of this service's contract (schemas/live_stats.py).
   */
  "POST /v1/internal/pipelines/live-stats": {
    query: undefined;
    takes: undefined;
    answers: LiveStatsResponse;
  };
  /**
   * Trigger the model-refit pipeline: the pricing model's numbers fitted again on every season stored,
   * into nba.model_versions with how they did on seasons they had not seen. Two or three minutes. The
   * daily-rankings trigger starts one when four weeks of new nights are in, or two with a miss that
   * lasts; this route is the same run on demand. It changes no price: one that passes is tried on the
   * nights that follow (`/model-trial`), and priced from once it held, or once it is adopted by hand
   * (`POST /v1/dashboard/model/versions/{id}/adopt`).
   */
  "POST /v1/internal/pipelines/model-refit": {
    query: undefined;
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the model-score pipeline: how far off the live projection's lines and chances to play were
   * on every night since that has no score yet, and on the last few nights again, into
   * nba.model_scores. It has no cron job of its own: the daily-rankings trigger starts it in the
   * background once the day's boards are stored. This route is the same run on demand.
   */
  "POST /v1/internal/pipelines/model-score": {
    query: {
      /** Score every night of the season again, not only the ones with no score. */
      force?: boolean;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the model-trial pipeline: the newest refit that passed, beside the numbers in force on the
   * nights since it was made. After a week of nights it is adopted and the engine prices from it, or
   * it did harm and never is. The daily-rankings trigger starts it on each morning with a night to
   * try; this route is the same run on demand. With no refit on trial, or no night since, it stores
   * nothing.
   */
  "POST /v1/internal/pipelines/model-trial": {
    query: undefined;
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the move ledger pipeline. Asks the backend to rebuild the move ledger (usr.move_outcomes)
   * of every league with a recent lineup snapshot: each add and drop, who made it, and what it earned.
   * Production reaches it through the post-game batch, after lineup_snapshots and player_game_stats;
   * this direct trigger skips those dependencies. A rebuild replaces each league's rows, so it is safe
   * to rerun.
   */
  "POST /v1/internal/pipelines/move-ledger": {
    query: undefined;
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the news feed pipeline: ESPN's injury notes and per-player news, Rotowire and RealGM into
   * nba.news_items, linked to the players and teams each item is about. Called every 5 minutes by the
   * 'news' cron job (an outside-source poll). No gate: each tick reads its share of the sources
   * (pipelines/news_feed.py). What follows a stored item is not started here. The store records
   * `news.to_read` with the items the news-claims reader reads, and the backend's trigger on the
   * item's player links records `dime.news` for an item about a player on a roster Dime listens on
   * (backend migration 0075); gofer's event jobs answer each.
   */
  "POST /v1/internal/pipelines/news": {
    query: undefined;
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the news-claims reader: a decision model (Jev, through OpenRouter) is asked what each new
   * injury, availability or lineup item says about each of its players' next game, and the answers are
   * stored in nba.news_claims. One it is sure of is written to the report log as a news claim, where
   * it moves the player's verdict until the NBA's report speaks (pipelines/news_claims.py;
   * NEWS_CLAIMS_LIVE=false keeps it in shadow). Called by gofer's 'news-claims' event job on each
   * `news.to_read` event (the news feed stored an item this reads; backend migration 0075), and
   * answers when the run is done. A run that leaves work (its cap, its time budget, a failed request,
   * a claim not written) sets `news.to_read` due again for itself, in 5 minutes, or 30 when it got
   * nothing done; one that leaves none drops that look. Each request costs a little, and nothing is
   * asked without an OpenRouter key, with the reader switched off, or once the month's cap is spent
   * (the run is then skipped, no run row); `force` runs it anyway, and the run then says why it asked
   * nothing.
   */
  "POST /v1/internal/pipelines/news-claims": {
    query: {
      /** Run even when nothing is unread (the dashboard's Run button). */
      force?: boolean;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /** Trigger the player advanced stats pipeline. Pass ?date=YYYY-MM-DD to backfill a specific date. */
  "POST /v1/internal/pipelines/player-advanced-stats": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the player ownership pipeline. Fetches ESPN ownership percentages for all players and
   * updates the nba.player_ownership table. Pass ?date=YYYY-MM-DD to backfill a specific date.
   */
  "POST /v1/internal/pipelines/player-ownership": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the player profiles pipeline. Fetches biographical and position data for all active
   * players and upserts to nba.players. Intended to run weekly (slow — fetches all active players from
   * NBA API). Pass ?date=YYYY-MM-DD to backfill a specific date.
   */
  "POST /v1/internal/pipelines/player-profiles": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the player rolling stats pipeline. Materializes L7, L14, and L30 rolling per-game averages
   * from player_game_stats into nba.player_rolling_stats. Depends on player_game_stats having fresh
   * data for the target date. Runs on its own, outside the post-game batch: it does not wait for the
   * night's game log, and a success here after the post-game window opens counts as the night's run,
   * so the batch will not run it again. Pass ?date=YYYY-MM-DD to backfill a specific date.
   */
  "POST /v1/internal/pipelines/player-rolling-stats": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the playoff bracket pipeline, then the postseason box scores. Fetches current NBA playoff
   * series standings from NBA Stats API (SeriesStandings) and upserts to nba.playoff_series. Then
   * starts game_history with no options: this season's play-in and playoff games and box scores,
   * reloaded whole. It runs in the background because two whole-postseason calls can outlast gofer's
   * 30 s request; its run has its own row in nba.pipeline_runs and alerts on failure like any run. The
   * response is the bracket's. gofer calls it on `playoffs.due` (services/calendar_looks.py; backend
   * migration 0075): the two run only on a postseason morning (the night just played is in the
   * postseason after this season's last regular-season night), and either way the route writes its
   * next look first: each postseason morning at 06:00 UTC, before the postseason its first morning,
   * otherwise again in 30 days. A next look that can't be written answers 503 before anything runs, so
   * the event sent again runs the two once. Whether the morning is a postseason one is read at the
   * look's due time, so a late delivery reads the morning it was for. With no body (by hand, or a
   * gofer still on its old daily clock) the two run as they always did (game_history idles outside the
   * postseason), and the next look is written too; there a look that can't be written is logged, and
   * the two still run.
   */
  "POST /v1/internal/pipelines/playoffs": {
    query: undefined;
    takes?: JobEvents | null;
    answers: PipelineResponse;
  };
  /**
   * Post-game pipelines for a night, started by what happens rather than a poll. gofer calls this on
   * two kinds of event (the trigger runner's bus): - `slate.final {dates}`: live stats has every game
   * of the night final and its box score stored (`/live-stats` records it once a night). -
   * `post_game.due {dates}`: the night is due another look, at a time this route set itself: a time
   * gate opens (02:00 CST for the ESPN snapshot), a failed run's retry comes round (15 minutes),
   * ESPN's batch is waited for, the window closes. The night before's look also sets one for the next
   * game night, an hour after its window's estimated opening, in case live stats never says final.
   * Each look decides per pipeline (gates.look_at_night): run now, wait until a time, or settled. A
   * pipeline runs once the ones it depends on have run tonight (or run before it in the same batch),
   * so dependents start on their dependency's success. The look sets the night's next due time
   * (ops.emit_due replaces the one before), and so does the end of every batch it dispatches, so
   * nothing asks again in between. A call with no event (by hand) looks at tonight. The first look
   * that finds every pipeline run closes the night: its durable row (`window_closed`, reason
   * `complete`) and nothing due after. A night still unfinished when the window closes is swept as
   * before: any pipeline with no successful run is recorded and alerted (`post_game_incomplete`). The
   * night the batch that stored the game log and season lines ends, `game_logs.stored {dates}` is
   * recorded once, which is what reprices the engine and (after the 03:15 ET day turn) builds the
   * morning's boards. Pass ?force=true to skip all gates (manual re-triggers or backfills). The
   * dependency rule is not a gate: a forced run of tonight's batch still skips a pipeline whose
   * dependency has not succeeded since the night's last tip. Pass ?date=YYYY-MM-DD to backfill a
   * specific date (implies force=true).
   */
  "POST /v1/internal/pipelines/post-game": {
    query: {
      /** Bypass all gates and dedup check. Use for backfills. */
      force?: boolean;
      /** Override game date (YYYY-MM-DD). Implies force=true. (YYYY-MM-DD) */
      date?: string;
    };
    takes?: JobEvents | null;
    answers: PipelineResponse;
  };
  /**
   * Pre-game: each team's daily actions and lineup alert, at the team's own times. gofer calls this on
   * events (the trigger runner's bus), with no clock: - `pre_game.due {teams}`: a team's next pre-game
   * time, which this route sets after each look at it (services.pre_game_schedule): its daily actions'
   * window opening (150 min before the first tip), its lineup alert's (its own minutes before), a
   * retry 15 min after a failed run, or the next game day's first. The backend sets it due at once
   * when the team's settings change or the team is added (migration 0073). One with no teams looks at
   * every team. - `schedule.changed {dates}` (a game moved, added or dropped): every team's times
   * again. A look runs what is due on the teams named, daily actions before the lineup alert, and
   * answers once they have run (each team is a backend call or two); then it sets each team's next
   * time, or drops it when nothing is switched on. A time that cannot be written fails the call (503)
   * so gofer sends the events again: a run already settled is not run twice (usr.notification_log).
   * Called with no events (by hand), every PRE_GAME pipeline gates itself as on the old 15-minute
   * tick: the window from the first tip, the dedup, a running pipeline. Pass ?force=true to skip those
   * gates. Pass ?date=YYYY-MM-DD to target a specific date (implies force=true).
   */
  "POST /v1/internal/pipelines/pre-game": {
    query: {
      /** Bypass window and dedup gates. Use for manual triggers or backfills. */
      force?: boolean;
      /** Override game date (YYYY-MM-DD). Implies force=true. (YYYY-MM-DD) */
      date?: string;
    };
    takes?: JobEvents | null;
    answers: PipelineResponse;
  };
  /**
   * Trigger the preseason-market pipeline. Snapshots ESPN draft ranks, auction values, and real-draft
   * crowd averages (ADP, average auction price) into nba.draft_market — plus projected stat lines into
   * nba.player_projections once ESPN publishes them — then cv-projection, which is built on the day's
   * ESPN line and gates itself on the same window. Both no-op outside the Aug 15 – Oct 31 window and
   * while the league has not rolled to the target season. gofer calls it on `preseason_market.due`
   * (services/calendar_looks.py; backend migration 0075): inside the window (at the look's due time,
   * so a late delivery reads the day it was for) the two run, outside it nothing does, and either way
   * the route first writes its next look (11:00 UTC each day of the window, else the window's next
   * opening). A next look that can't be written answers 503 before anything runs, so the event sent
   * again runs the snapshot once. The day's rosters come from player-profiles' own clock five minutes
   * before (every player's current team, a new signing's nba.players row), so the snapshot can attach
   * ESPN's rank and line to him. With no body (by hand, the dashboard's Run, or a gofer still on its
   * old daily clock) it runs as it always did: player-profiles first, then the two, each whatever the
   * one before it did; and it writes the next look too (a look that can't be written is logged there,
   * and the chain still runs). The response is the market run's.
   */
  "POST /v1/internal/pipelines/preseason-market": {
    query: {
      /** Override snapshot date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
      /** Override the ESPN league to pull from (must be rolled to the target season). */
      league_id?: number;
    };
    takes?: JobEvents | null;
    answers: PipelineResponse;
  };
  /**
   * Trigger the season-history pipeline. Writes one row per player per completed regular season into
   * nba.player_history — the Court Vision projection's input. Manual: the one-time backfill passes
   * every season wanted; the yearly append passes nothing, after the regular season ends.
   */
  "POST /v1/internal/pipelines/season-history": {
    query: {
      /**
       * Seasons to write, e.g. `seasons=2023-24&seasons=2024-25`. Omit for the season just finished.
       * Left out, it reads as [].
       */
      seasons?: string[];
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  /**
   * Trigger the team stats pipeline. Fetches season-to-date stats for all 30 NBA teams from NBA API
   * (base counting stats + advanced efficiency metrics) and upserts to nba.team_stats. Runs on its
   * own, outside the post-game batch: it does not wait for the night's game log, and a success here
   * after the post-game window opens counts as the night's run, so the batch will not run it again.
   * Pass ?date=YYYY-MM-DD to backfill a specific date.
   */
  "POST /v1/internal/pipelines/team-stats": {
    query: {
      /** Override game date (YYYY-MM-DD). Omit for automatic date. (YYYY-MM-DD) */
      date?: string;
    };
    takes: undefined;
    answers: PipelineResponse;
  };
  "POST /v1/internal/quality/run": {
    query: {
      /** Optional comma-separated check names */
      checks?: string;
      /** Who triggered this run (manual|schedule|ci). Left out, it reads as "manual". */
      triggered_by?: string;
    };
    takes: undefined;
    answers: DataQualityRunResponse;
  };
  "GET /v1/internal/quality/runs": {
    query: {
      /** Left out, it reads as 20. */
      limit?: number;
    };
    takes: undefined;
    answers: DataQualityRunListResponse;
  };
  "GET /v1/internal/quality/runs/{run_id}": {
    query: undefined;
    takes: undefined;
    answers: DataQualityRunResponse;
  };
  /**
   * One Railway event. 200 unless the owners should hear of it and couldn't be told: Railway tries
   * again then.
   */
  "POST /v1/webhooks/railway": {
    query: undefined;
    takes: { [key: string]: unknown };
    answers: { [key: string]: unknown };
  };
}
