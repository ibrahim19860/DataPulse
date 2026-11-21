"""Runtime settings (stored in the database, editable on the Settings page)
and secrets (read from environment variables or a local .env file)."""
from __future__ import annotations

import os
import re

from .database import Database

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

DEFAULTS = {
    "watch_dir": "etl_data",          # contains raw/ and transformed/
    "interval_seconds": 15,           # how often the scheduler scans the folder
    "recheck_seconds": 300,           # re-check unchanged files this often (keeps freshness honest)
    "stale_minutes": 10,              # a watched file not updated for this long is stale
    "scheduler_paused": False,
    "email_enabled": False,
    "email_recipients": "",           # comma-separated
    "email_max_per_hour": 20,         # safety cap so a flapping pipeline can't flood inboxes
}

_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def load_env(path: str | None = None):
    """Minimal .env loader: KEY=value lines, existing env vars win."""
    path = path or os.path.join(BASE_DIR, ".env")
    if not os.path.isfile(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


class SettingsError(ValueError):
    pass


class Settings:
    def __init__(self, db: Database):
        self.db = db

    def get(self, key: str):
        v = self.db.get_setting(key)
        return DEFAULTS[key] if v is None else v

    def all(self) -> dict:
        return {k: self.get(k) for k in DEFAULTS}

    def update(self, values: dict) -> dict:
        clean = {}
        for key, val in values.items():
            if key not in DEFAULTS or val is None:
                continue
            default = DEFAULTS[key]
            if isinstance(default, bool):
                clean[key] = val if isinstance(val, bool) else str(val).lower() in ("1", "true", "on", "yes")
            elif isinstance(default, int):
                try:
                    clean[key] = int(float(val))
                except (TypeError, ValueError):
                    raise SettingsError(f"{key.replace('_', ' ').capitalize()} must be a number.")
            else:
                clean[key] = str(val).strip()
        if "interval_seconds" in clean and not 5 <= clean["interval_seconds"] <= 3600:
            raise SettingsError("Scan interval must be between 5 and 3600 seconds.")
        if "recheck_seconds" in clean and clean["recheck_seconds"] < 30:
            raise SettingsError("Re-check interval must be at least 30 seconds.")
        if "stale_minutes" in clean and clean["stale_minutes"] < 1:
            raise SettingsError("Stale limit must be at least 1 minute.")
        if "email_max_per_hour" in clean and not 1 <= clean["email_max_per_hour"] <= 200:
            raise SettingsError("Email limit must be between 1 and 200 per hour.")
        if "watch_dir" in clean and not clean["watch_dir"]:
            raise SettingsError("Watch folder is required.")
        if "email_recipients" in clean:
            emails = [e.strip() for e in clean["email_recipients"].replace(";", ",").split(",") if e.strip()]
            bad = [e for e in emails if not _EMAIL.match(e)]
            if bad:
                raise SettingsError(f"Not a valid email address: {', '.join(bad)}")
            clean["email_recipients"] = ", ".join(emails)
        for k, v in clean.items():
            self.db.set_setting(k, v)
        return self.all()

    def recipients(self) -> list[str]:
        return [e.strip() for e in self.get("email_recipients").split(",") if e.strip()]

    def watch_path(self) -> str:
        p = os.path.expanduser(self.get("watch_dir"))
        return p if os.path.isabs(p) else os.path.join(BASE_DIR, p)
