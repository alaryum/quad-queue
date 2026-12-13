"""The delivery rules are independent of the database and the transport."""

from dataclasses import dataclass
from enum import StrEnum


class Stage(StrEnum):
    SEND = "send"
    RECONCILE = "reconcile"
    POLL = "poll"
    DONE = "done"
    REVIEW = "review"


class Outcome(StrEnum):
    SENT = "sent"
    UNCERTAIN = "uncertain"
    CONFIRMED = "confirmed"
    MISSING = "missing"
    WAITING = "waiting"
    REPLY = "reply"


@dataclass(frozen=True)
class Transition:
    stage: Stage
    delay: float = 0
    misses: int = 0


def on_expiry(stage: Stage) -> Stage:
    """Losing a sender is ambiguous. Losing a reader only costs a read."""
    if stage == Stage.SEND:
        return Stage.RECONCILE
    return stage


def transition(stage: Stage, outcome: Outcome, misses: int = 0) -> Transition:
    """A missing receipt can be a visibility delay. Never resend on a timeout."""
    match stage, outcome:
        case Stage.SEND, Outcome.SENT:
            return Transition(Stage.POLL)
        case Stage.SEND, Outcome.UNCERTAIN:
            return Transition(Stage.RECONCILE)
        case Stage.RECONCILE, Outcome.CONFIRMED:
            return Transition(Stage.POLL)
        case Stage.RECONCILE, Outcome.MISSING:
            if misses == 0:
                return Transition(Stage.RECONCILE, delay=60, misses=1)
            return Transition(Stage.REVIEW, misses=2)
        case Stage.POLL, Outcome.WAITING:
            return Transition(Stage.POLL, delay=10)
        case ((Stage.POLL | Stage.RECONCILE), Outcome.REPLY):
            return Transition(Stage.DONE)
        case _:
            raise ValueError(f"Cannot apply {outcome} while in {stage}")
