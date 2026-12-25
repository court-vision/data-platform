"""What the backend answers the AI spend page: a report, a bill check and a cap's own fields."""

CAP = {"cap_micros": 100_000_000, "default_cap_micros": 100_000_000, "cap_set": False,
       "updated_at": None, "updated_by": None}
REPORT = {
    "as_of": "2026-11-20T12:00:00Z", "month_start": "2026-11-01", "since": "2026-10-22", "days": 30,
    "turn_max_micros": 1_000_000, "read_max_micros": 300_000,
    "lines": [{"line": "desk", "spent_micros": 12_340_000, "open_micros": 1_000_000, **CAP}],
    "app": {"spent_micros": 12_410_000, "open_micros": 1_000_000, **CAP},
    "rows": [{"day": "2026-11-20", "line": "autopilot", "feature": "checkin", "detail": "morning", "user_id": 1,
              "team_id": 22, "cost_micros": 70_000, "open_micros": 0, "entries": 1}],
    "usage": [{"day": "2026-11-20", "feature": "chat", "model": "claude-opus-5-5", "records": 3, "model_calls": 5,
               "input_tokens": 1_000, "output_tokens": 200, "cache_read_input_tokens": 9_000,
               "cache_creation_input_tokens": 0, "cost_micros": 40_000}],
    "users": [{"user_id": 1, "email": "me@courtvision.dev", "allowed": True,
               "desk": {"spent_micros": 12_340_000, **CAP},
               "autopilot": {"spent_micros": 70_000, "cap_micros": None, "default_cap_micros": None,
                             "cap_set": False, "updated_at": None, "updated_by": None}}],
    "teams": [{"team_id": 22, "user_id": 1, "name": "Mine"}],
}

BILL = {
    "state": "ok", "message": None, "read_at": "2026-11-26T12:30:00Z", "refreshed_at": "2026-11-26T08:00:00Z",
    "months": [{"month": "2026-10-01", "billed_micros": 10_255_000, "ours_micros": 10_000_000,
                "ledger_micros": 9_800_000, "open_micros": 0},
               {"month": "2026-11-01", "billed_micros": 7_710_000, "ours_micros": 7_300_000,
                "ledger_micros": 3_950_000, "open_micros": 1_000_000}],
    "days": [{"day": "2026-11-26", "billed_micros": 1_500_000, "ours_micros": 1_500_000,
              "ledger_micros": 1_200_000, "open_micros": 1_000_000}],
    "keys": [{"api_key_id": "apikey_app", "name": "court-vision-prod", "hint": "sk-ant-api03-R2D...igAA",
              "ours": True, "billed_micros": 7_300_000}],
}
