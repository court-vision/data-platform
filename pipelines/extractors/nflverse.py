"""
nflverse's files: every NFL game, line, roster and report since 1999, as CSV.

They are assets of the releases of github.com/nflverse/nflverse-data (CC-BY 4.0: a page that shows the numbers
credits nflverse), rebuilt every night of the season, and need no key. A season's files are there once its first game
has been played (`NotPublished` before), and some of the older ones only unpacked.
"""

from __future__ import annotations

import csv
import gzip
import io
from collections.abc import Iterator, Sequence
from typing import Any, Optional

import requests  # noqa: TID251 nflverse's client

from core.settings import settings
from cv_core.resilience import NetworkError, RateLimitError, ServerError, with_retry
from pipelines.extractors.base import BaseExtractor

RELEASES = "https://github.com/nflverse/nflverse-data/releases/download"
#: The largest file (a season of daily depth charts) is some 20 MB, and takes a few seconds
TIMEOUT = 60


class NotPublished(LookupError):
    """nflverse has no such file, or not yet."""


def read_rows(content: bytes, columns: Sequence[str]) -> Iterator[dict[str, str]]:
    """The rows of a CSV, gzipped or not, cut down to these columns; one that the file hasn't got is left out."""
    packed = content[:2] == b"\x1f\x8b"
    with io.TextIOWrapper(gzip.open(io.BytesIO(content)) if packed else io.BytesIO(content), encoding="utf-8", newline="") as text:
        reader = csv.reader(text)
        at = {name: i for i, name in enumerate(next(reader, []))}
        wanted = [(name, at[name]) for name in columns if name in at]
        for row in reader:
            yield {name: row[i] for name, i in wanted}


class NflverseExtractor(BaseExtractor):
    """Reads one file of a release at a time."""

    def __init__(self) -> None:
        super().__init__("nflverse")

    def extract(self, **kwargs: Any) -> Any:
        raise NotImplementedError("Use rows")

    def rows(self, file: str, columns: Sequence[str]) -> Iterator[dict[str, str]]:
        """`file` is the release and the name in it: `injuries/injuries_2026`. The download is held packed and read as the
        rows are asked for, so a large file never lies unpacked in memory."""
        content = self.fetch(f"{file}.csv.gz") or self.fetch(f"{file}.csv")
        if content is None:
            raise NotPublished(file)
        return read_rows(content, columns)

    @with_retry(max_attempts=settings.retry_max_attempts, base_delay=settings.retry_base_delay, max_delay=settings.retry_max_delay)
    def fetch(self, file: str) -> Optional[bytes]:
        try:
            response = requests.get(f"{RELEASES}/{file}", timeout=TIMEOUT)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            raise NetworkError(f"nflverse did not answer for {file}: {type(e).__name__}") from e
        if response.status_code == 404:
            return None
        if response.status_code == 429:
            raise RateLimitError("nflverse rate limited")
        if response.status_code >= 500:
            raise ServerError("nflverse server error", status_code=response.status_code)
        response.raise_for_status()
        self.log.info("nflverse_file_read", file=file, bytes=len(response.content))
        return response.content
