"""The `nba` tables only the data platform has a use for. The ones the backend reads or writes too are in cv_core.db.models.nba."""

from db.models.nba.cron_job_run import CronJobRun
from db.models.nba.injury_reports import InjuryReport, InjuryReportLine
from db.models.nba.model_scores import ModelScore
from db.models.nba.model_versions import ModelVersion
from db.models.nba.morning_inputs import MorningInputs
from db.models.nba.night_lines import NightLine
from db.models.nba.night_prices import NightPrice
from db.models.nba.pipeline_batch import PipelineBatch
from db.models.nba.playoff_series import PlayoffSeries

__all__ = [
    # How the pricing model's stored lines did, a night at a time
    "ModelScore",
    "NightLine",
    "NightPrice",
    # The model's numbers fitted again, and which of them are live
    "ModelVersion",
    # What a replay of the pricing model needs: each morning as it was read, the old injury reports
    "MorningInputs",
    "InjuryReport",
    "InjuryReportLine",
    # Gofer audit
    "CronJobRun",
    # Batch decision audit
    "PipelineBatch",
    # Playoff bracket
    "PlayoffSeries",
]
