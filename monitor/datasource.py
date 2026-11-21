"""PipelineDataSource: reads pipeline output from supported structured sources
(CSV files and SQLite tables). New source types subclass PipelineDataSource."""
from __future__ import annotations

import csv
import os
import re
import sqlite3
from abc import ABC, abstractmethod
from datetime import datetime, timezone

from .models import PipelineConfiguration, PipelineOutput

# Relative source paths are resolved against the project folder so the
# sample pipelines work wherever the project is unzipped.
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def resolve_path(path: str) -> str:
    path = os.path.expanduser(path)
    return path if os.path.isabs(path) else os.path.join(BASE_DIR, path)


NULL_TOKENS = {"", "null", "none", "na", "n/a", "nan", "nil"}


class DataSourceError(Exception):
    """Raised when pipeline output cannot be read (missing file, bad table...)."""


def normalise(value):
    if value is None:
        return None
    if isinstance(value, str) and value.strip().lower() in NULL_TOKENS:
        return None
    return value


class PipelineDataSource(ABC):
    @abstractmethod
    def load(self) -> PipelineOutput: ...

    @staticmethod
    def for_config(config: PipelineConfiguration) -> "PipelineDataSource":
        if config.source_type == "csv":
            return CSVDataSource(resolve_path(config.source_path))
        if config.source_type == "sqlite":
            return SQLiteTableDataSource(resolve_path(config.source_path), config.table_name)
        raise DataSourceError(f"Unsupported source type: {config.source_type}")


class CSVDataSource(PipelineDataSource):
    def __init__(self, path: str):
        self.path = path

    def load(self) -> PipelineOutput:
        if not os.path.isfile(self.path):
            raise DataSourceError(f"CSV file not found: {self.path}")
        try:
            with open(self.path, newline="", encoding="utf-8-sig") as f:
                reader = csv.DictReader(f)
                columns = list(reader.fieldnames or [])
                rows = [{c: normalise(r.get(c)) for c in columns} for r in reader]
        except (OSError, csv.Error, UnicodeDecodeError) as e:
            raise DataSourceError(f"Could not read CSV: {e}") from e
        mtime = datetime.fromtimestamp(os.path.getmtime(self.path), tz=timezone.utc)
        return PipelineOutput(columns=columns, rows=rows, last_modified=mtime)


_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class SQLiteTableDataSource(PipelineDataSource):
    def __init__(self, db_path: str, table: str):
        self.db_path = db_path
        self.table = table

    def load(self) -> PipelineOutput:
        if not os.path.isfile(self.db_path):
            raise DataSourceError(f"Database file not found: {self.db_path}")
        if not _IDENT.match(self.table or ""):
            raise DataSourceError(f"Invalid table name: {self.table!r}")
        try:
            conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
            try:
                cur = conn.execute(f'SELECT * FROM "{self.table}"')
                columns = [d[0] for d in cur.description]
                rows = [{c: normalise(v) for c, v in zip(columns, r)} for r in cur.fetchall()]
            finally:
                conn.close()
        except sqlite3.Error as e:
            raise DataSourceError(f"Could not read table {self.table}: {e}") from e
        mtime = datetime.fromtimestamp(os.path.getmtime(self.db_path), tz=timezone.utc)
        return PipelineOutput(columns=columns, rows=rows, last_modified=mtime)
