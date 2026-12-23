"""The tables only the data platform has a use for. The ones the backend reads or writes too are in cv_core.db.models."""

from .data_quality_check import DataQualityCheck
from .data_quality_run import DataQualityRun

__all__ = [
    'DataQualityRun',
    'DataQualityCheck',
]
