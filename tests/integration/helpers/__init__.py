#!/usr/bin/env python3
# Copyright 2022 Canonical Ltd.
# See LICENSE file for licensing details.
import itertools
import logging
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path

import psycopg2
import requests
import yaml
from jubilant import Juju, Status, all_agents_idle

METADATA = yaml.safe_load(Path("./metadata.yaml").read_text())
DATABASE_APP_NAME = "postgresql"
APPLICATION_NAME = "postgresql-test-app"
DATA_INTEGRATOR_APP_NAME = "data-integrator"
DATABASE_DEFAULT_NAME = "postgres"


class SecretNotFoundError(Exception):
    """Raised when a secret is not found."""


logger = logging.getLogger(__name__)


def get_patroni_cluster(unit_ip: str) -> dict[str, str]:
    resp = requests.get(f"https://{unit_ip}:8008/cluster", verify=False)
    return resp.json()


def db_connect(
    host: str, password: str, username: str = "operator", database: str = "postgres"
) -> psycopg2.extensions.connection:
    """Returns psycopg2 connection object linked to postgres db in the given host.

    Args:
        host: the IP of the postgres host
        password: user password
        username: username to connect with
        database: database to connect to

    Returns:
        psycopg2 connection object linked to postgres db, under "operator" user.
    """
    return psycopg2.connect(
        f"dbname='{database}' user='{username}' host='{host}' password='{password}' connect_timeout=10"
    )


@contextmanager
def fast_forward(juju: Juju, interval: str = "10s") -> Generator[None]:
    """Run update-status hooks every `interval` inside the context (back to 5m on exit)."""
    juju.model_config({"update-status-hook-interval": interval})
    try:
        yield
    finally:
        juju.model_config({"update-status-hook-interval": "5m"})


def wait_for_apps_status(status_fn: Callable[..., bool], *apps: str) -> Callable[[Status], bool]:
    """Return a wait condition: agents idle and apps in the status checked by status_fn.

    Args:
        status_fn: jubilant status function, e.g. jubilant.all_active.
        apps: the applications to check.
    """
    return lambda status: all_agents_idle(status, *apps) and status_fn(status, *apps)


### Ported Mysql jubilant helpers


def execute_queries_on_unit(
    unit_address: str, username: str, password: str, queries: list[str], database: str
) -> list:
    """Execute given PostgreSQL queries on a unit.

    Args:
        unit_address: The public IP address of the unit to execute the queries on
        username: The PostgreSQL username
        password: The PostgreSQL password
        queries: A list of queries to execute
        database: Database to execute in

    Returns:
        A list of rows that were potentially queried
    """
    with (
        psycopg2.connect(
            f"dbname='{database}' user='{username}' host='{unit_address}' password='{password}' connect_timeout=10"
        ) as connection,
        connection.cursor() as cursor,
    ):
        for query in queries:
            cursor.execute(query)
        output = list(itertools.chain(*cursor.fetchall()))

    return output
