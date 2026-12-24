import logging
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import docker
import docker.errors
import pytest
import sqlalchemy

from omniload.target.clickhouse import ClickhouseDestination
from tests.util.common import get_testdata_path
from tests.warehouse.manager import get_remote_filesystem_services, registry
from tests.warehouse.settings import (
    DESTINATIONS,
    MATRICES,
    MATRIX_VARIABLE,
    SOURCES,
    in_reduced_matrix,
    selected_matrix,
)

logger = logging.getLogger(__name__)


def _explicit_test_targets(config) -> list[Path] | None:
    """Return the collection paths resolved by pytest's argument parser.

    Return None when an argument cannot be placed, such as `.` or `src`: it may
    select any test, so no caller can narrow the run from the other arguments.
    """
    targets = []
    for arg in config.args:
        raw_path = arg.split("::", 1)[0]
        path = Path(raw_path)
        if not path.is_absolute():
            normalized = raw_path.removeprefix("./")
            if normalized.split("/", 1)[0] not in {"tests", "examples", "omniload"}:
                return None
            path = Path(config.rootpath) / normalized
        targets.append(path.resolve())
    return targets


def _only_main_filesystem_tests(config) -> bool:
    """Return whether every explicit pytest target is in main/filesystem."""
    filesystem_root = (Path(config.rootpath) / "tests/main/filesystem").resolve()
    targets = _explicit_test_targets(config)
    if not targets:
        return False
    return all(
        target == filesystem_root or filesystem_root in target.parents
        for target in targets
    )


def _only_exasol_tests(config) -> bool:
    """Return whether every explicit pytest target is the opt-in Exasol module.

    That module starts its own Exasol container and uses none of the shared ones.
    """
    exasol_tests = (
        Path(config.rootpath) / "tests/warehouse/db/test_exasol.py"
    ).resolve()
    targets = _explicit_test_targets(config)
    if not targets:
        return False
    return all(target == exasol_tests for target in targets)


def _only_managed_runtime_tests(config) -> bool:
    """Return whether every explicit pytest target is in warehouse/managed.

    Those tests start their own emulator and use none of the shared containers.
    """
    managed_root = (Path(config.rootpath) / "tests/warehouse/managed").resolve()
    targets = _explicit_test_targets(config)
    if not targets:
        return False
    return all(
        target == managed_root or managed_root in target.parents for target in targets
    )


def _only_bigquery_tests(config) -> bool:
    """Return whether every explicit pytest target is the BigQuery emulator module."""
    bigquery_tests = (
        Path(config.rootpath) / "tests/warehouse/db/test_bigquery.py"
    ).resolve()
    targets = _explicit_test_targets(config)
    if not targets:
        return False
    return all(target == bigquery_tests for target in targets)


def _remote_filesystem_tests_selected(config) -> bool:
    """Return whether the invocation can collect the remote emulator test module."""
    if hasattr(config, "workerinput"):
        return config.workerinput["remote_filesystem_tests_selected"]
    if _integration_deselected(config):
        return False
    remote_tests = (
        Path(config.rootpath) / "tests/main/filesystem/test_remote_integration.py"
    ).resolve()
    targets = _explicit_test_targets(config)
    # No targets, or one that cannot be placed, may collect the module.
    if not targets:
        return True
    return any(
        target == remote_tests or target in remote_tests.parents for target in targets
    )


def _bigquery_emulator_selected(config) -> bool:
    """Return whether the invocation should boot the BigQuery emulator."""
    if hasattr(config, "workerinput"):
        return config.workerinput["bigquery_emulator_selected"]
    if _integration_deselected(config):
        return False
    bigquery_tests = (
        Path(config.rootpath) / "tests/warehouse/db/test_bigquery.py"
    ).resolve()
    targets = _explicit_test_targets(config)
    # No targets, or one that cannot be placed, may collect the module.
    if not targets:
        return True
    return any(
        target == bigquery_tests or target in bigquery_tests.parents
        for target in targets
    )


def _all_managed_containers(config):
    containers = set(SOURCES.values()) | set(DESTINATIONS.values())
    if _remote_filesystem_tests_selected(config):
        containers |= set(get_remote_filesystem_services().values())
    if _bigquery_emulator_selected(config):
        containers.add(registry.bigquery)
    return containers


def _managed_containers(config):
    containers = set()
    if not (
        _only_main_filesystem_tests(config)
        or _only_exasol_tests(config)
        or _only_bigquery_tests(config)
        or _only_managed_runtime_tests(config)
    ):
        containers |= set(SOURCES.values()) | set(DESTINATIONS.values())
    if _remote_filesystem_tests_selected(config):
        containers |= set(get_remote_filesystem_services().values())
    if _bigquery_emulator_selected(config):
        containers.add(registry.bigquery)
    return containers


def pytest_configure(config):
    logging.getLogger("urllib3.connectionpool").setLevel(logging.INFO)
    logging.getLogger("testcontainers.core.waiting_utils").setLevel(logging.WARNING)
    logging.getLogger("testcontainers.core.container").setLevel(logging.WARNING)
    try:
        selected_matrix()
    except ValueError as exc:
        raise pytest.UsageError(str(exc)) from exc
    if is_master(config):
        config.shared_directory = tempfile.mkdtemp()


def pytest_report_header(config):
    """Name the database matrix, since xdist does not report deselected tests."""
    if _integration_deselected(config):
        return None
    matrix = selected_matrix()
    return f"database matrix: {matrix}, {MATRICES[matrix]} ({MATRIX_VARIABLE})"


def pytest_configure_node(node):
    """xdist hook"""
    node.workerinput["shared_directory"] = node.config.shared_directory
    node.workerinput["remote_filesystem_tests_selected"] = (
        _remote_filesystem_tests_selected(node.config)
    )
    node.workerinput["bigquery_emulator_selected"] = _bigquery_emulator_selected(
        node.config
    )


def pytest_sessionstart(session):
    start_containers(session.config)


def pytest_sessionfinish(session, exitstatus):
    stop_containers(session.config)
    stop_containers_more(session.config)


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    """Auto-mark the Docker/credential-backed warehouse subtree as `integration`.

    Path-based so it is independent of import mode, and `tryfirst` so the marker
    is present before pytest's own `-m` deselection runs.

    Then deselect the database pairs that the selected matrix leaves out.
    """
    for item in items:
        if "warehouse" in item.path.parts:
            item.add_marker(pytest.mark.integration)

    if selected_matrix() == "full":
        return
    selected, deselected = [], []
    for item in items:
        params = item.callspec.params if hasattr(item, "callspec") else {}
        kept = in_reduced_matrix(item.nodeid, params)
        (selected if kept else deselected).append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected


def _docker_available():
    try:
        docker.from_env().ping()
        return True
    except Exception:
        return False


def _integration_deselected(config):
    # Skip the DB-matrix boot only for the canonical `-m "not integration"`
    # (what `poe test-fast` runs). Match exactly rather than by substring: a
    # compound expression like `not integration or smoke` *can* still select
    # integration-marked tests, and a wrong skip would fail them, while a missed
    # skip merely wastes boot time. So anything fancier errs toward booting.
    return (config.option.markexpr or "").strip() == "not integration"


def pytest_ignore_collect(collection_path: Path, config) -> bool | None:
    """Avoid importing emulator-only tests in the Docker-free fast lane."""
    if not _integration_deselected(config):
        return None
    remote_tests = (
        Path(config.rootpath) / "tests/main/filesystem/test_remote_integration.py"
    ).resolve()
    if collection_path.resolve() == remote_tests:
        return True
    return None


def _skip_containers(config):
    return _integration_deselected(config) or not _docker_available()


@pytest.fixture(scope="session")
def shared_directory(request):
    """
    Returns a unique and temporary directory which can be shared by
    master or worker nodes in xdist runs.
    https://hackebrot.github.io/pytest-tricks/shared_directory_xdist/
    """
    if is_master(request.config):
        return request.config.shared_directory
    else:
        return request.config.workerinput["shared_directory"]


def is_master(config):
    """True if the code running the given pytest.config object is running in a xdist master
    node or not running xdist at all.
    """
    return not hasattr(config, "workerinput")


@pytest.fixture(scope="session")
def testdata_path() -> Path:
    """Path to the test data directory, as pytest fixture."""
    return get_testdata_path()


@pytest.fixture(autouse=True)
def restore_bigquery_emulator_env():
    """Keep a test's BigQuery emulator env var from leaking into later tests."""
    previous = os.environ.get("BIGQUERY_EMULATOR_HOST")
    yield
    if previous is None:
        os.environ.pop("BIGQUERY_EMULATOR_HOST", None)
    else:
        os.environ["BIGQUERY_EMULATOR_HOST"] = previous


@pytest.fixture(scope="session", autouse=True)
def manage_containers(request, shared_directory):
    # Set every lock directory on both controller and workers. Container boot is
    # still filtered below, but fixture polling must not depend on both processes
    # deriving exactly the same target set from their invocation arguments.
    for container in _all_managed_containers(request.config):
        container.lock_dir = shared_directory  # ty: ignore[invalid-assignment, missing-attribute, unused-ignore-comment]


def start_containers(config):
    if _skip_containers(config):
        return
    if is_worker(config):
        return

    unique_containers = [x for x in _managed_containers(config) if x is not None]

    for container in unique_containers:
        container.lock_dir = config.shared_directory  # ty: ignore[invalid-assignment, missing-attribute, unused-ignore-comment]

    with ThreadPoolExecutor() as executor:
        futures = {
            executor.submit(container.start_fully): container
            for container in unique_containers
        }

    # ThreadPoolExecutor.__exit__ has joined every start_fully() call by now. Record
    # each container's startup failure as a per-container marker instead of re-raising
    # the first one here. This hook runs in pytest_sessionstart (before collection), so
    # a single re-raise INTERNALERRORs the whole session and runs zero tests, gating
    # every integration test on the least-reliable container. With markers,
    # DockerService.start() fails or skips only the tests that depend on the dead
    # container; every other integration test still runs. #67's loud surfacing is kept
    # (required containers fail their dependents with the real cause) and #73 already
    # dumped the dead container's own logs to stderr. Containers that came up stay up
    # and are torn down by pytest_sessionfinish, which now runs because we don't raise.
    unsupported = None
    for future, container in futures.items():
        exc = future.exception()
        if exc is None:
            continue
        record = getattr(container, "record_start_failure", None)
        if record is None:
            # A non-DockerService service (e.g. a local ephemeral one) can't carry a
            # marker, so its failure can't be isolated; fall back to failing the
            # session rather than silently swallowing a real startup error.
            unsupported = unsupported or future
            continue
        logger.error(
            "Container %r failed to start: %r", getattr(container, "id", container), exc
        )
        record(exc)

    if unsupported is not None:
        unsupported.result()  # re-raise with traceback; cannot be isolated


def stop_containers(config):
    if _skip_containers(config):
        return
    if is_worker(config):
        return

    should_manage_containers = os.environ.get("PYTEST_XDIST_WORKER", "gw0") == "gw0"
    if not should_manage_containers:
        return

    unique_containers = [x for x in _managed_containers(config) if x is not None]

    for container in unique_containers:
        try:
            container.stop_fully()
        except Exception:
            logger.exception(f"Failed to stop container: {getattr(container, 'id')}")  # noqa: B009


def stop_containers_more(config):
    """
    More containers clean-up.

    On the controller, at the end of the session, also stop all other
    containers not tracked by `SOURCES` or `DESTINATIONS`.
    """
    if _skip_containers(config):
        return
    if is_worker(config):
        return
    shared_directory = config.shared_directory
    shutdown_files = Path(shared_directory).glob("*.shutdown")
    docker_client = docker.DockerClient.from_env()
    for shutdown_file in shutdown_files:
        container_id = shutdown_file.stem
        try:
            container = docker_client.containers.get(container_id)
        except docker.errors.NotFound:
            continue
        container.remove(force=True)
    docker_client.close()


def is_worker(config):
    """True if the code running the given pytest.config object is running in a xdist master
    node or not running xdist at all.
    """
    return hasattr(config, "workerinput")


@pytest.fixture(scope="session", autouse=True)
def autocreate_db_for_clickhouse():
    """
    patches ClickhouseDestination to autocreate dest tables if they don't exist
    """
    dlt_dest = ClickhouseDestination().dlt_dest

    def patched_dlt_dest(uri, **kwargs):
        parsed_table = ClickhouseDestination.table_capability.parse(
            kwargs["dest_table"]
        )
        db = parsed_table.schema
        dest_engine = sqlalchemy.create_engine(uri)
        with dest_engine.connect() as dest_conn:
            dest_conn.exec_driver_sql(f"CREATE DATABASE IF NOT EXISTS {db}")
        dest_engine.dispose()
        return dlt_dest(uri, **kwargs)

    patcher = patch("omniload.target.clickhouse.ClickhouseDestination.dlt_dest")
    mock = patcher.start()
    mock.side_effect = patched_dlt_dest
    yield
    patcher.stop()
