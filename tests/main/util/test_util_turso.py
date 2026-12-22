"""Turso utility behavior outside a real sync server."""

import logging
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from omniload import ValidationError
from omniload.util import turso as turso_util
from omniload.util.turso import (
    RemoteTurso,
    parse_turso_uri,
    stage_turso_replica,
)


def test_parse_turso_uri_rejects_another_scheme():
    with pytest.raises(ValidationError, match="Not a Turso URI"):
        parse_turso_uri("postgres://host/db")


SENTINEL = "sentinel-secret-token-value"


def test_stage_replica_connects_reads_and_removes_the_directory(tmp_path, monkeypatch):
    target = RemoteTurso(url="https://db.example", auth_token=SENTINEL)
    paths = []

    def sync_connect(turso_target, path):
        assert turso_target is target
        paths.append(Path(path))
        Path(path).write_text("replica")
        return SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(turso_util, "sync_connect", sync_connect)

    with stage_turso_replica(target, staging_root=str(tmp_path)) as uri:
        replica = paths[0]
        assert replica.exists()
        assert uri == f"sqlite+turso:///{replica.resolve().as_posix()}"

    assert not replica.parent.exists()


def test_stage_replica_warns_when_cleanup_fails(tmp_path, monkeypatch, caplog):
    target = RemoteTurso(url="https://db.example")
    monkeypatch.setattr(
        turso_util,
        "sync_connect",
        lambda turso_target, path: SimpleNamespace(close=lambda: None),
    )

    def fail_rmtree(path):
        raise OSError("busy")

    monkeypatch.setattr(shutil, "rmtree", fail_rmtree)

    with caplog.at_level(logging.WARNING):
        with stage_turso_replica(target, staging_root=str(tmp_path)) as uri:
            assert uri.startswith("sqlite+turso:///")

    assert "Could not remove the Turso replica" in caplog.text
    assert list(tmp_path.glob("turso-replica-*"))
