# Copyright 2022 Canonical Ltd.
# See LICENSE file for licensing details.
import logging

import jubilant
import pytest
from tenacity import Retrying, stop_after_delay, wait_fixed

from . import architecture
from .helpers import APPLICATION_NAME

logger = logging.getLogger(__name__)


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--controller",
        action="store",
        help="Juju controller to use; defaults to the current controller.",
    )
    parser.addoption(
        "--model",
        action="store",
        help="Juju model to use; defaults to a temporary model for each test module.",
    )
    parser.addoption(
        "--keep-models",
        action="store_true",
        help="Keep temporary models after the tests.",
    )


@pytest.fixture(scope="session")
def charm():
    # Return str instead of pathlib.Path since python-libjuju's model.deploy(), juju deploy, and
    # juju bundle files expect local charms to begin with `./` or `/` to distinguish them from
    # Charmhub charms.
    return f"./postgresql-watcher_ubuntu@24.04-{architecture.architecture}.charm"


@pytest.fixture(scope="module")
def juju(request: pytest.FixtureRequest):
    """Pytest fixture that wraps :meth:`jubilant.with_model`.

    This adds command line parameter ``--keep-models`` (see help for details).
    """
    model = request.config.getoption("--model")
    keep_models = bool(request.config.getoption("--keep-models"))

    if model:
        juju = jubilant.Juju(model=model)
        yield juju
    else:
        with jubilant.temp_model(keep=keep_models) as juju:
            yield juju


@pytest.fixture()
def juju_continuous_writes(juju: jubilant.Juju) -> None:
    """Clear continuous writes at the end, like the async HA fixture."""
    yield
    for attempt in Retrying(stop=stop_after_delay(60 * 5), wait=wait_fixed(3), reraise=True):
        with attempt:
            unit = next(iter(juju.status().apps[APPLICATION_NAME].units))
            action = juju.run(unit, "clear-continuous-writes")
            assert action.results["result"] == "True", "Unable to clear up continuous_writes table"
