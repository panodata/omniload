"""Logging setup honors the environment and verbosity flags."""

import logging

import pytest

from omniload.util.log import setup_logging


@pytest.fixture(autouse=True)
def restore_log_levels():
    names = ("", "urllib3.connectionpool", "omniload", "sqlalchemy", "pymongo")
    root = logging.getLogger()
    original_levels = {name: logging.getLogger(name).level for name in names}
    original_handlers = list(root.handlers)
    yield
    root.handlers[:] = original_handlers
    for name, level in original_levels.items():
        logging.getLogger(name).setLevel(level)


def test_debug_env_sets_debug_level_and_verbose_enables_omniload(monkeypatch):
    monkeypatch.setenv("DEBUG", "1")

    setup_logging(verbose=True)

    assert logging.getLogger("urllib3.connectionpool").level == logging.DEBUG
    assert logging.getLogger("omniload").level == logging.DEBUG


def test_debug_flag_configures_third_party_loggers_from_env(monkeypatch):
    monkeypatch.delenv("DEBUG", raising=False)
    monkeypatch.setenv("DEBUG_SQLALCHEMY", "yes")
    monkeypatch.setenv("DEBUG_PYMONGO", "no")

    setup_logging(level=logging.DEBUG, debug=True)

    assert logging.getLogger("sqlalchemy").level == logging.DEBUG
    assert logging.getLogger("pymongo").level == logging.INFO

    monkeypatch.setenv("DEBUG_SQLALCHEMY", "no")
    monkeypatch.setenv("DEBUG_PYMONGO", "yes")

    setup_logging(level=logging.DEBUG, debug=True)

    assert logging.getLogger("sqlalchemy").level == logging.INFO
    assert logging.getLogger("pymongo").level == logging.DEBUG
