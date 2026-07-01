"""Python callables referenced by dotted path in the YAML configs."""

from __future__ import annotations

import logging

log = logging.getLogger(__name__)


def extract(source: str, **context) -> str:
    log.info("Extracting from %s", source)
    return source


def transform(**context) -> None:
    upstream = context["ti"].xcom_pull(task_ids="extract")
    log.info("Transforming payload from %s", upstream)


def notify(channel: str = "#data-alerts", **context) -> None:
    log.info("Run %s finished, notifying %s", context["run_id"], channel)
