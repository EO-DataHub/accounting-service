import logging
import threading
from typing import Any

import click
from eodhp_utils.pulsar.messages import WorkspaceCreditStatusTransition
from eodhp_utils.runner import get_pulsar_client, log_component_version, run, setup_logging
from pulsar.schema import JsonSchema

from accounting_service import db
from accounting_service.configuration import ConfigurationError
from accounting_service.ingester.messager import (
    AccountingIngesterMessager,
    ConsumptionSampleRateIngesterMessager,
    WorkspaceSettingsIngesterMessager,
)
from accounting_service.relay import start_relay_thread
from accounting_service.settings import get_settings


def load_config_file(filename: str = "/etc/eodh/accounting.conf") -> None:
    try:
        with open(filename) as f, db.get_sessionmaker()() as session:
            db.insert_configuration(session, f)
            session.commit()
    except FileNotFoundError:
        logging.warning("Configuration file %s not found - not loading item or price data", filename)
    except ConfigurationError:
        # Deliberately fatal. The ingester loads this before it starts consuming, so carrying
        # on would price events against a config an operator has already got wrong.
        logging.fatal("Configuration file %s is not valid - refusing to start", filename)
        raise


@click.command
@click.option("--takeover", "-t", is_flag=True, default=False, help="Run in takeover mode.")
@click.option("-v", "--verbose", count=True)
@click.option("--pulsar-url")
@click.option("--config-file", default="/etc/eodh/accounting.conf")
def cli(takeover: bool, verbose: int, config_file: str, pulsar_url: str | None = None) -> None:
    setup_logging(verbosity=verbose)
    log_component_version("accounting-service")

    load_config_file(config_file)

    messagers: dict[str, Any] = {
        "billing-events": AccountingIngesterMessager(),
        "workspace-settings": WorkspaceSettingsIngesterMessager(),
        "billing-events-consumption-rate-samples": ConsumptionSampleRateIngesterMessager(),
    }
    # The relay's producer comes from the runner's own client: get_pulsar_client keeps one per
    # process, and `run` below picks up this one. It is created with the listener-thread count
    # `run` uses by default, so creating it first changes nothing about consumption.
    settings = get_settings()
    producer = get_pulsar_client(pulsar_url=pulsar_url).create_producer(
        settings.PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS,
        # pulsar-client annotates `schema` with the type of its default, BytesSchema, though it
        # takes any Schema.
        schema=JsonSchema(WorkspaceCreditStatusTransition),  # pyright: ignore[reportArgumentType]
    )
    start_relay_thread(db.get_sessionmaker(), producer, settings.TRANSITION_RELAY_INTERVAL, threading.Event())

    run(
        messagers,
        "accounting-ingester",
        takeover_mode=takeover,
        pulsar_url=pulsar_url,
    )


if __name__ == "__main__":
    cli()
