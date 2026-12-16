"""The relay: sends recorded credit status transitions to Pulsar (T16, ADR 0002).

`settle_credit_status` writes each transition in the transaction that caused it, with
`published_at` empty. The relay polls for those rows and sends them, oldest first, keyed by
workspace. It runs on a thread in the ingester. The API and `billing-admin` hold no producer:
their transitions wait here for the next tick.
"""

import logging
import threading
from datetime import UTC, datetime
from decimal import Decimal
from typing import Protocol

from eodhp_utils.pulsar.messages import WorkspaceCreditStatusTransition
from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from accounting_service.models import CreditStatusTransition

# One advisory lock for every relay, in a namespace of its own. Taken without waiting: a relay
# that finds another relay's tick in progress skips its own tick rather than queue behind it.
# Two relays that interleaved could send one workspace's transitions out of order (P7).
_RELAY_LOCK = (0x7417, 0)


class Producer(Protocol):
    """What the relay needs of a `pulsar.Producer`: a send that raises when it fails."""

    def send(self, content: WorkspaceCreditStatusTransition, *, partition_key: str) -> object: ...


def _plain(value: Decimal) -> str:
    # Never scientific notation, and every stored digit kept (P3).
    return format(value, "f")


def as_message(transition: CreditStatusTransition) -> WorkspaceCreditStatusTransition:
    """The transition as the message contract spells it."""
    return WorkspaceCreditStatusTransition(
        uuid=str(transition.uuid),
        workspace=transition.workspace,
        status=transition.status.value,
        previous_status=transition.previous_status.value,
        balance=_plain(transition.balance),
        allowance=_plain(transition.allowance) if transition.allowance is not None else None,
        at=transition.at.isoformat(),
    )


class TransitionRelay:
    def tick(self, session: Session, producer: Producer) -> int:
        """Send every transition that is due, oldest first, and mark each one published.

        Stops at the first send that fails, so no later transition overtakes it: that one and
        every later one stay due, and the next tick starts with it (P5). Commits before it
        returns, which also releases the lock. Returns how many it sent.

        A commit that fails after a send leaves the sent rows due, so they go again next tick.
        Delivery is at least once, and consumers deduplicate on `uuid`.
        """
        if not session.execute(select(func.pg_try_advisory_xact_lock(*_RELAY_LOCK))).scalar_one():
            session.rollback()
            return 0

        sent = 0
        try:
            for transition in CreditStatusTransition.due(session):
                try:
                    producer.send(as_message(transition), partition_key=transition.workspace)
                except Exception:
                    # Whatever the producer raised, the order guarantee means stopping here.
                    logging.exception(
                        "Could not send credit status transition %s for %s - it and every later one wait for the next tick",
                        transition.uuid,
                        transition.workspace,
                    )
                    break

                transition.mark_published(datetime.now(UTC))
                sent += 1
        finally:
            session.commit()

        if sent:
            logging.info("Sent %d credit status transitions", sent)

        return sent


def start_relay_thread(
    session_factory: sessionmaker[Session], producer: Producer, interval: float, stop: threading.Event
) -> threading.Thread:
    """Run the relay every `interval` seconds on a daemon thread until `stop` is set.

    A tick that raises, for example because the database is unreachable, is logged and the next
    one runs as usual: the rows it did not send stay due.
    """
    relay = TransitionRelay()

    def loop() -> None:
        while not stop.is_set():
            try:
                with session_factory() as session:
                    relay.tick(session, producer)
            except Exception:
                logging.exception("Credit status relay tick failed")

            stop.wait(interval)

    thread = threading.Thread(target=loop, name="credit-status-relay", daemon=True)
    thread.start()

    return thread
