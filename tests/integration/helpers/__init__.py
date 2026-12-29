#!/usr/bin/env python3
# Copyright 2022 Canonical Ltd.
# See LICENSE file for licensing details.
import contextlib
import itertools
import logging
import subprocess
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path

import psycopg2
import requests
import yaml
from jubilant import Juju, Status, all_agents_idle
from single_kernel_postgresql.config.literals import PEER_RELATION
from tenacity import Retrying, stop_after_attempt, stop_after_delay, wait_fixed

from .juju import get_secret_by_label, get_unit_address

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


def are_writes_increasing(
    juju: Juju,
    down_unit: str | list[str] | None = None,
    use_ip_from_inside: bool = False,
    extra_model: Juju | None = None,
    app_name: str = DATABASE_APP_NAME,
) -> None:
    """Verify writes increase with the original retries and down-unit handling."""
    if juju.status().model.type != "caas":
        down_units = [down_unit] if isinstance(down_unit, str) or not down_unit else down_unit
        writes, _ = count_writes(
            juju,
            down_unit=down_units[0],
            use_ip_from_inside=use_ip_from_inside,
            extra_model=extra_model,
            app_name=app_name,
        )
        logger.info(f"Initial writes {writes}")
        for attempt in Retrying(stop=stop_after_delay(60 * 3), wait=wait_fixed(3), reraise=True):
            with attempt:
                more_writes, _ = count_writes(
                    juju,
                    down_unit=down_units[0],
                    use_ip_from_inside=use_ip_from_inside,
                    extra_model=extra_model,
                    app_name=app_name,
                )
                logger.info(f"Retry writes {more_writes}")
                for member, count in writes.items():
                    if "/".join(member.split(".", 1)[-1].rsplit("-", 1)) in down_units:
                        continue
                    assert more_writes[member] > count, (
                        f"{member}: writes not continuing to DB (current writes: {more_writes[member]} - previous writes: {count})"
                    )
        return


def count_writes(
    juju: Juju,
    down_unit: str | None = None,
    use_ip_from_inside: bool = False,
    extra_model: Juju | None = None,
    app_name: str = DATABASE_APP_NAME,
) -> tuple[dict[str, int], dict[str, int]]:
    """Count writes, retaining the HA model selection and member exclusions."""
    app = app_name
    password = get_password(juju, app)
    members = []
    for model in [juju, extra_model]:
        if model is None:
            continue
        status = model.status()
        for unit_name in status.apps[app].units:
            if unit_name != down_unit:
                members_data = get_patroni_cluster(
                    get_ip_from_inside_the_unit(juju, unit_name)
                    if use_ip_from_inside
                    else get_unit_ip(juju, unit_name)
                )["members"]
                for member_data in members_data:
                    member_data["model"] = status.model.name
                members.extend(members_data)
                break
    down_ips = []
    if down_unit:
        for unit_name, unit in juju.status().apps[app].units.items():
            if unit_name == down_unit:
                down_ips.append(unit.public_address)
                down_ips.append(get_unit_ip(juju, unit_name))
    return count_writes_on_members(members, password, down_ips)


def count_writes_on_members(members, password, down_ips) -> tuple[dict[str, int], dict[str, int]]:
    count = {}
    maximum = {}
    for member in members:
        if member["role"] != "replica" and member["host"] not in down_ips:
            host = member["host"]
            connection_string = (
                f"dbname='{APPLICATION_NAME.replace('-', '_')}_database' user='operator'"
                f" host='{host}' password='{password}' connect_timeout=10"
            )
            member_name = f"{member['model']}.{member['name']}"
            connection = None
            try:
                with (
                    psycopg2.connect(connection_string) as connection,
                    connection.cursor() as cursor,
                ):
                    cursor.execute("SELECT COUNT(number), MAX(number) FROM continuous_writes;")
                    results = cursor.fetchone()
                    count[member_name] = results[0]
                    maximum[member_name] = results[1]
            except psycopg2.Error:
                count[member_name] = -1
                maximum[member_name] = -1
            finally:
                if connection is not None:
                    connection.close()
    return count, maximum


def get_unit_ip(juju: Juju, unit_name: str, model: Juju | None = None) -> str:
    """Get the VM machine IP or the K8s pod address, as in the HA helpers."""
    status = juju.status()
    if status.model.type == "caas":
        return get_unit_address(juju, unit_name)
    if model is None:
        application = unit_name.split("/")[0]
        for name, _unit in status.apps[application].units.items():
            if name == unit_name:
                break
        return instance_ip(juju, status.machines[_unit.machine].hostname)
    return get_unit_address(juju, unit_name)


def get_ip_from_inside_the_unit(juju: Juju, unit_name: str) -> str:
    """Get the addresses reported by hostname -I inside the unit."""
    return juju.cli("exec", "--unit", unit_name, "--", "hostname", "-I").splitlines()[0].strip()


def instance_ip(juju: Juju, instance: str) -> str | None:
    """Translate a machine hostname to its IP using the original machines output."""
    output = juju.cli("machines")
    for line in output.splitlines():
        if instance in line:
            return line.split()[2]
    return None


def get_postgresql_app_name(
    juju: Juju, application_name: str = "postgresql", model: Juju | None = None
) -> str | None:
    """Return the first PostgreSQL application, as in the original HA helpers."""
    status = (model or juju).status()
    for app, app_status in status.apps.items():
        if application_name in app_status.charm and DATABASE_APP_NAME not in app_status.charm:
            return app
    return None


def get_password(juju: Juju, app_name: str, user: str = "operator") -> str | None:
    """Return the password of a PostgreSQL system user from the charm's app secret."""
    secret = get_secret_by_label(juju, f"{PEER_RELATION}.{app_name}.app")
    return secret.get(f"{user}-password")


def check_writes(
    juju: Juju,
    use_ip_from_inside: bool = False,
    extra_model: Juju | None = None,
    app_name: str = DATABASE_APP_NAME,
) -> int:
    """Compare the test-app's final count with each member, using the original retries."""
    total_expected_writes = stop_continuous_writes(juju)
    for attempt in Retrying(stop=stop_after_attempt(3), wait=wait_fixed(5), reraise=True):
        with attempt:
            actual_writes, max_number_written = count_writes(
                juju,
                use_ip_from_inside=use_ip_from_inside,
                extra_model=extra_model,
                app_name=app_name,
            )
            for member, count in actual_writes.items():
                logger.info(
                    f"member: {member}, count: {count}, max_number_written: {max_number_written[member]}, total_expected_writes: {total_expected_writes}"
                )
                assert count == max_number_written[member], (
                    f"{member}: writes to the db were missed: count of actual writes ({count}) on {member} different from the max number written ({max_number_written[member]})."
                )
                assert total_expected_writes == count, f"{member}: writes to the db were missed."
    return total_expected_writes


def stop_continuous_writes(juju: Juju) -> int:
    """Stop continuous writes and return the last written value."""
    unit = next(iter(juju.status().apps[DATABASE_APP_NAME].units))
    action = juju.run(unit, "stop-continuous-writes")
    return int(action.results["writes"])


def cut_network_from_unit(machine_name: str) -> None:
    """Cut network from a LXC container by masking eth0."""
    cut_network_command = f"lxc config device add {machine_name} eth0 none"
    subprocess.check_call(cut_network_command.split())


def cut_network_from_unit_without_ip_change(machine_name: str) -> None:
    """Cut network with the original LXC limits, preserving the unit IP address."""
    override_command = f"lxc config device override {machine_name} eth0"
    with contextlib.suppress(subprocess.CalledProcessError):
        subprocess.check_call(override_command.split())
    limit_set_command = f"lxc config device set {machine_name} eth0 limits.egress=0kbit"
    subprocess.check_call(limit_set_command.split())
    limit_set_command = f"lxc config device set {machine_name} eth0 limits.ingress=1kbit"
    subprocess.check_call(limit_set_command.split())
    limit_set_command = f"lxc config device set {machine_name} eth0 limits.priority=10"
    subprocess.check_call(limit_set_command.split())


def get_ha_cluster_roles(
    juju: Juju, unit_name: str, use_ip_from_inside: bool = False
) -> dict[str, list[str]]:
    """Read cluster roles with the original HA address selection and retries."""
    unit_ip = (
        get_ip_from_inside_the_unit(juju, unit_name)
        if use_ip_from_inside
        else get_unit_ip(juju, unit_name)
    )
    members = {"replicas": [], "primaries": [], "sync_standbys": []}
    member_list = get_patroni_cluster(unit_ip)["members"]
    logger.info(f"Cluster members are: {member_list}")
    for member in member_list:
        role = member["role"]
        name = "/".join(member["name"].rsplit("-", 1))
        if role == "leader":
            members["primaries"].append(name)
        elif role == "sync_standby":
            members["sync_standbys"].append(name)
        else:
            members["replicas"].append(name)
    return members


def get_machine_from_unit(juju: Juju, unit_name: str) -> str:
    """Get the machine hostname by running hostname on the unit."""
    return juju.cli("exec", "--unit", unit_name, "--", "hostname").strip()


def get_primary_from_app(juju: Juju, app: str, down_unit: str | None = None) -> str | None:
    """Ask each available unit for the primary, without changing the original selection."""
    for unit_name in juju.status().apps[app].units:
        if unit_name != down_unit:
            primary = juju.run(unit_name, "get-primary").results.get("primary", "None")
            if primary == "None":
                continue
            return primary
    return None


def restore_network_for_unit(machine_name: str) -> None:
    """Restore network by removing the eth0 mask from a LXC container."""
    restore_network_command = f"lxc config device remove {machine_name} eth0"
    subprocess.check_call(restore_network_command.split())


def restore_network_for_unit_without_ip_change(machine_name: str) -> None:
    """Restore network by clearing the same LXC limits as the original helper."""
    limit_set_command = f"lxc config device set {machine_name} eth0 limits.egress="
    subprocess.check_call(limit_set_command.split())
    limit_set_command = f"lxc config device set {machine_name} eth0 limits.ingress="
    subprocess.check_call(limit_set_command.split())
    limit_set_command = f"lxc config device set {machine_name} eth0 limits.priority="
    subprocess.check_call(limit_set_command.split())


def stop_machine(machine_name: str) -> None:
    """Stop the LXD machine where a unit runs."""
    subprocess.check_call(f"lxc stop {machine_name}".split())
