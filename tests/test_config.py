from __future__ import annotations

from pathlib import Path

import pytest

from pyscripts.codeconfig import CodeConfigError
from pyscripts.config import Settings, get_settings


@pytest.mark.parametrize(
    "missing",
    [("CONFIG_TOKEN",), ("CONFIG_BASE_URL",), ("CONFIG_TOKEN", "CONFIG_BASE_URL")],
)
def test_bootstrap_requires_both_process_variables(
    monkeypatch, tmp_path, missing, codeconfig_reads
):
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(
        "CONFIG_BASE_URL=https://config.example\nCONFIG_TOKEN=cfg_file\n"
        "PYSCRIPTS_DATABASE_PASSWORD=legacy\n"
    )
    monkeypatch.setenv("PYSCRIPTS_DATABASE_URL", "sqlite+aiosqlite:///:memory:")
    for key in missing:
        monkeypatch.delenv(key)
    with pytest.raises(CodeConfigError, match="CONFIG_BASE_URL and CONFIG_TOKEN"):
        Settings()
    assert codeconfig_reads == []


def test_only_remote_keys_and_model_defaults_are_used(
    tmp_path, monkeypatch, platform_config
):
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("PYSCRIPTS_CONTRACT_CACHE_ROOT=/ignored")
    monkeypatch.setenv("PYSCRIPTS_CONTRACT_CACHE_ROOT", "/also-ignored")
    assert Settings().contract_cache_root == Path("/tmp/pyscripts-contracts")
    monkeypatch.setitem(platform_config, "PYSCRIPTS_CONTRACT_CACHE_ROOT", "/remote")
    assert Settings().contract_cache_root == Path("/remote")


def test_one_snapshot_per_process(monkeypatch, platform_config, codeconfig_reads):
    get_settings.cache_clear()
    try:
        monkeypatch.setitem(
            platform_config, "PYSCRIPTS_DATABASE_PASSWORD", "from-codeconfig"
        )
        first = get_settings()
        monkeypatch.setitem(platform_config, "PYSCRIPTS_DATABASE_PASSWORD", "changed")
        assert get_settings() is first
        assert first.sqlalchemy_url.password == "from-codeconfig"
        assert codeconfig_reads == ["/api/v1/config"]
    finally:
        get_settings.cache_clear()
