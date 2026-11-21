"""EmailNotifier: sends alert emails through Mailtrap's Email API.

    MAILTRAP_API_TOKEN  API token from Mailtrap (Sending Domains > your domain > Integration, or API Tokens)
    EMAIL_FROM          sender address on a Mailtrap sending domain
                        (default hello@demomailtrap.co: the demo domain, which can only
                        send to the Mailtrap account owner's own address)
    EMAIL_FROM_NAME     optional display name

Credentials come from environment variables or the .env file and are never
stored in the database or shown in the web page.
"""
from __future__ import annotations

import json
import os
import threading
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from .database import Database
from .settings import Settings

MAILTRAP_URL = "https://send.api.mailtrap.io/api/send"
# Cloudflare in front of Mailtrap blocks Python's default "Python-urllib" user agent (error 1010),
# so every request identifies the app explicitly.
USER_AGENT = "PipelineHealthMonitor/2.0 (+https://github.com; python)"
DEMO_SENDER = "hello@demomailtrap.co"


class EmailError(RuntimeError):
    pass


class MailtrapProvider:
    name = "Mailtrap"

    def __init__(self, http_post=None):
        self.http_post = http_post or _http_post

    @staticmethod
    def configured() -> bool:
        return bool(os.environ.get("MAILTRAP_API_TOKEN", "").strip())

    @staticmethod
    def missing() -> str:
        return "MAILTRAP_API_TOKEN"

    @staticmethod
    def sender() -> str:
        return os.environ.get("EMAIL_FROM", "").strip() or DEMO_SENDER

    def send(self, to, subject, text):
        body = {"from": {"email": self.sender(), "name": os.environ.get("EMAIL_FROM_NAME", "Pipeline Health Monitor")},
                "to": [{"email": t} for t in to], "subject": subject, "text": text, "category": "Pipeline alert"}
        status, resp = self.http_post(MAILTRAP_URL, body,
                                      {"Authorization": f"Bearer {os.environ['MAILTRAP_API_TOKEN'].strip()}"})
        if status >= 300:
            try:
                data = json.loads(resp)
                errors = data.get("errors") or ([data["title"]] if data.get("title") else [resp])
                detail = "; ".join(map(str, errors))
            except (ValueError, AttributeError):
                detail = str(resp)[:200]
            if "1010" in detail or "cloudflare" in detail.lower():
                detail = "Cloudflare blocked the request (error 1010)"
            if status == 401:
                detail = "Mailtrap rejected the API token"
            elif self.sender() == DEMO_SENDER and status in (400, 403, 422):
                detail += " (the demo sender can only email your own Mailtrap account address)"
            raise EmailError(f"{detail} (HTTP {status})")


def _http_post(url, payload, headers):
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), method="POST",
                                 headers={"Accept": "application/json", "Content-Type": "application/json",
                                          "User-Agent": USER_AGENT, **headers})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")
    except urllib.error.URLError as e:
        raise EmailError(f"Couldn't reach Mailtrap: {e.reason}")


# ----------------------------------------------------------------- notifier
class EmailNotifier:
    def __init__(self, db: Database, settings: Settings, base_url: str = "http://127.0.0.1:5000",
                 provider=None, background: bool = True, explain=None):
        self.db = db
        self.settings = settings
        self.base_url = base_url.rstrip("/")
        self._provider = provider
        self.background = background
        self.explain = explain     # callable(pipeline_id) -> diagnosis text, added to the email

    @property
    def provider(self):
        return self._provider or MailtrapProvider()

    def configured(self) -> bool:
        return self.provider.configured()

    def status(self) -> str:
        p = self.provider
        if not p.configured():
            return f"Email isn't set up yet: add {p.missing()} to the .env file and restart the app."
        sender = p.sender()
        if not self.settings.get("email_enabled"):
            return f"{p.name} is ready to send from {sender}, but email alerts are turned off."
        if not self.settings.recipients():
            return "Email alerts are on, but no recipients are listed."
        demo = " (demo sender: only your own Mailtrap account address will receive them)" if sender == DEMO_SENDER else ""
        return f"Sending alerts through {p.name} from {sender} to {', '.join(self.settings.recipients())}{demo}."

    # ----------------------------------------------------------------- send
    def notify(self, notification_id: int):
        """Called by AlertService for every new notification."""
        if not self.settings.get("email_enabled"):
            self.db.set_email_status(notification_id, "off")
            return
        if not self.configured() or not self.settings.recipients():
            self.db.set_email_status(notification_id, "not set up")
            return
        hour_ago = (datetime.now(timezone.utc) - timedelta(hours=1)).replace(microsecond=0).isoformat()
        if self.db.emails_sent_since(hour_ago) >= int(self.settings.get("email_max_per_hour")):
            self.db.set_email_status(notification_id, "skipped: hourly limit")
            return
        self.db.set_email_status(notification_id, "sending")
        if self.background:
            threading.Thread(target=self._send_notification, args=(notification_id,), daemon=True).start()
        else:
            self._send_notification(notification_id)

    def _send_notification(self, nid: int):
        n = self.db.get_notification(nid)
        if not n:
            return
        link = f"{self.base_url}/notifications/{nid}"
        why = ""
        if self.explain:
            try:
                why = self.explain(n["pipeline_id"]) or ""
            except Exception:
                why = ""
        subject = f"[{n['status']}] {n['pipeline_name']} needs attention"
        text = (f"{n['message']}\n\n" + (f"What went wrong\n{why}\n\n" if why else "")
                + f"Open the result: {link}\n\nSent by Data Pipeline Health Monitor at {n['created_at'].replace('T', ' ')}.")
        try:
            self.send(subject, text)
            self.db.set_email_status(nid, "sent")
        except Exception as e:  # report, never crash the scheduler
            self.db.set_email_status(nid, f"failed: {_short(e)}")

    def send(self, subject: str, text: str, to: list[str] | None = None):
        p = self.provider
        if not p.configured():
            raise EmailError(f"Email isn't set up: missing {p.missing()}.")
        to = to or self.settings.recipients()
        if not to:
            raise EmailError("No recipients configured.")
        p.send(to, subject, text)

    def send_test(self):
        self.send("Test alert from Pipeline Health Monitor",
                  "Email alerts are working. You'll get a message like this, with an explanation of what went "
                  f"wrong, when a pipeline turns Warning or Critical.\n\nDashboard: {self.base_url}/")


def _short(e: Exception) -> str:
    return str(e).splitlines()[0][:140] or e.__class__.__name__
