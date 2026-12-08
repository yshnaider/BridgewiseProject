"""What the test clients report about each action: a log line plus an Allure step.

action(log, title, **details): one finished action, e.g.
    action(log, "POST /v1/prices -> 202", request=body, response=text)
- logs "title | name: detail | ..." (the log attachment, and the terminal on failure);
- adds an Allure step with that title, each detail attached to it (JSON pretty-printed).

For a wait whose duration matters, use `with allure.step(...)` instead: the step then
spans the wait, and the actions inside it become its sub-steps.
"""

import json
import logging

import allure

MAX_LOG_DETAIL = 500  # characters of each detail in the log line; attachments are never cut


def action(log: logging.Logger, title: str, **details: object) -> None:
    texts = {name: as_text(value) for name, value in details.items() if value is not None}
    shown = {name: text for name, text in texts.items() if text}  # no empty attachments
    log.info(" | ".join([title] + [f"{name}: {shorten(text)}" for name, text in shown.items()]))
    with allure.step(title):
        for name, text in shown.items():
            attach(name, text)


def as_text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    return value if isinstance(value, str) else json.dumps(value)


def shorten(text: str) -> str:
    return text if len(text) <= MAX_LOG_DETAIL else text[:MAX_LOG_DETAIL] + f"... ({len(text)} chars)"


def attach(name: str, text: str) -> None:
    """Attach text to the current step; valid JSON is pretty-printed and shown as JSON."""
    try:
        pretty = json.dumps(json.loads(text), indent=2)
    except ValueError:
        allure.attach(text, name=name, attachment_type=allure.attachment_type.TEXT)
    else:
        allure.attach(pretty, name=name, attachment_type=allure.attachment_type.JSON)
