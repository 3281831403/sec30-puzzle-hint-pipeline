"""谜题提示下发.

Records are 提示 over one puzzle hint delivery run.  A probe asks how many
records share one family value and which leading identifiers come back."""

from . import cache, index, ingest, pipeline, query, report
from .pipeline import Pipeline, run

__all__ = ["Pipeline", "run", "cache", "index", "ingest", "pipeline", "query", "report"]
