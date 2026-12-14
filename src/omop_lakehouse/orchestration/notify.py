"""Failure notifications: the configurable integration point of the orchestrator (ADR-010).

The catalog lists notifiers under `notifications`; each final step failure (after its retries) is sent to all of
them:
- `log`: an ERROR record in the orchestrator's log;
- `file`: one JSON line per failure appended to a local file (default data/_orchestration/alerts.jsonl);
- `webhook`: an HTTPS POST of JSON (`{"text": ..., "event": {...}}`, the shape Slack and Microsoft Teams incoming
  webhooks accept). The URL comes from the environment variable named by `url_env` and is never stored in the
  repository; without the variable the notifier is off.
A failure event carries run ids, source, step, attempt, exit code, classification and the last line of the step's
output (at most 300 characters): no data rows. A notifier that fails is logged and never hides the step failure.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol

from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import utc_now

LOG = logging.getLogger("omop_lakehouse.orchestration")


class Notifier(Protocol):
    name: str

    def send(self, event: dict[str, Any]) -> None: ...


def summary(event: dict[str, Any]) -> str:
    return (f"omop_lakehouse pipeline: step {event.get('step')} of {event.get('source')} failed after "
            f"{event.get('attempts')} attempt(s) ({event.get('classification')}, exit {event.get('exit_code')}); "
            f"pipeline run {event.get('pipeline_run_id')}. {event.get('message', '')}").strip()


class LogNotifier:
    name = "log"

    def send(self, event: dict[str, Any]) -> None:
        LOG.error(summary(event))


class FileNotifier:
    name = "file"

    def __init__(self, path: Path):
        self.path = path

    def send(self, event: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"ts": utc_now(), **event}) + "\n")


class WebhookNotifier:
    name = "webhook"

    def __init__(self, url: str, timeout: float = 10.0,
                 opener: Callable[..., Any] = urllib.request.urlopen):
        if not url.startswith("https://"):
            raise ValueError("webhook URL must use https")
        self.url, self.timeout, self.opener = url, timeout, opener

    def send(self, event: dict[str, Any]) -> None:
        body = json.dumps({"text": summary(event), "event": event}).encode("utf-8")
        request = urllib.request.Request(self.url, data=body, method="POST",  # noqa: S310 - https only, above
                                         headers={"Content-Type": "application/json"})
        with self.opener(request, timeout=self.timeout) as response:
            if not 200 <= response.status < 300:
                raise RuntimeError(f"webhook answered HTTP {response.status}")


def build(configs: tuple[dict[str, Any], ...] | list[dict[str, Any]],
          environ: dict[str, str] | None = None) -> list[Notifier]:
    environ = dict(os.environ) if environ is None else environ
    notifiers: list[Notifier] = []
    for config in configs:
        kind = config.get("type")
        if kind == "log":
            notifiers.append(LogNotifier())
        elif kind == "file":
            notifiers.append(FileNotifier(repo_root() / config.get("path", "data/_orchestration/alerts.jsonl")))
        elif kind == "webhook":
            url = environ.get(str(config.get("url_env", "")), "")
            if url:
                notifiers.append(WebhookNotifier(url, float(config.get("timeout_seconds", 10))))
        else:
            raise ValueError(f"unknown notifier type {kind!r} (log, file, webhook)")
    return notifiers


def send_all(notifiers: list[Notifier], event: dict[str, Any]) -> list[str]:
    """Send to every notifier; returns the names of those that failed (logged, never raised)."""
    failed = []
    for notifier in notifiers:
        try:
            notifier.send(event)
        except Exception as exc:  # noqa: BLE001 - a broken notifier must not hide the step failure
            LOG.warning("notifier %s failed: %s: %s", notifier.name, type(exc).__name__, exc)
            failed.append(notifier.name)
    return failed
