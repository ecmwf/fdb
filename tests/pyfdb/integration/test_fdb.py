# SPDX-FileCopyrightText: 2025- European Centre for Medium-Range Weather Forecasts (ECMWF)
# SPDX-License-Identifier: Apache-2.0

import pathlib

import pytest
import yaml

from pyfdb import FDB


def test_initialization():
    fdb = FDB()
    assert fdb


def test_fdb_config_default():
    assert FDB()


def test_fdb_config_wrong_type():
    with pytest.raises(ValueError, match="Config: Unknown config type, must be str, dict or Path"):
        fdb = FDB(0)

        assert fdb


def test_fdb_config_fixture(read_only_fdb_setup):
    fdb = FDB(read_only_fdb_setup)
    assert fdb


def test_fdb_config_equality(read_only_fdb_setup):
    pyfdb_config_str = FDB(read_only_fdb_setup)
    assert pyfdb_config_str

    pyfdb_config_path = FDB(read_only_fdb_setup)
    assert pyfdb_config_path

    config_dict = yaml.safe_load(read_only_fdb_setup.read_bytes())
    pyfdb_config_dict = FDB(config_dict)
    assert pyfdb_config_dict

    print(pyfdb_config_str)
    print(pyfdb_config_path)
    print(pyfdb_config_dict)

    selection = {
        "type": "an",
        "class": "ea",
        "domain": "g",
    }

    elements_str = list(pyfdb_config_str.status(selection))
    elements_path = list(pyfdb_config_path.status(selection))
    elements_dict = list(pyfdb_config_dict.status(selection))

    print(elements_str)
    print(elements_dict)
    print(elements_str)

    assert all(x == y == z for (x, y, z) in zip(elements_str, elements_path, elements_dict))


def test_fdb_app_config(read_only_fdb_setup):
    app_config_str = r"""---
        useSubToc: true
    """

    fdb = FDB(read_only_fdb_setup, app_config_str)
    assert fdb

    print("Check for app config propagation:")
    print(fdb.config())

    system_config, app_config = fdb.config()
    assert "useSubToc" in app_config
    assert app_config["useSubToc"] is True

    fdb_no_app_config = FDB(read_only_fdb_setup)
    print(fdb_no_app_config.config())
    print("Check for empty app config:")
    system_config_no_app_config, app_config_no_app_config = fdb_no_app_config.config()

    assert system_config == system_config_no_app_config
    assert app_config
    assert len(app_config_no_app_config) == 0


def test_fdb_app_config_only_config_file_discovery(read_only_fdb_setup, monkeypatch):
    monkeypatch.setenv("FDB5_CONFIG_FILE", str(read_only_fdb_setup))

    app_config = {"useSubToc": True}
    fdb = FDB(app_config=app_config)

    system_config, returned_app_config = fdb.config()
    assert system_config.pop("configSource") == str(read_only_fdb_setup)
    assert system_config == yaml.safe_load(read_only_fdb_setup.read_text())
    assert returned_app_config == app_config
    print(fdb.config())


def test_fdb_app_config_only_env_config_discovery(read_only_fdb_setup, monkeypatch):
    config_yaml = read_only_fdb_setup.read_text()
    monkeypatch.setenv("FDB5_CONFIG", config_yaml)

    app_config = {"useSubToc": True}
    fdb = FDB(app_config=app_config)

    system_config, returned_app_config = fdb.config()
    assert system_config.pop("configSource") == "environment"
    assert system_config == yaml.safe_load(config_yaml)
    assert returned_app_config == app_config
    print(fdb.config())


def test_fdb_app_config_only_without_discovery(function_tmp, monkeypatch):
    for variable in ("FDB5_CONFIG", "FDB_CONFIG", "FDB5_CONFIG_FILE", "FDB_CONFIG_FILE"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv("FDB_HOME", str(function_tmp))

    app_config = {"useSubToc": True}
    fdb = FDB(app_config=app_config)

    system_config, returned_app_config = fdb.config()
    assert not system_config
    assert returned_app_config == app_config
    print(fdb.config())


def test_fdb_app_config_only_use_sub_toc(empty_fdb_setup, build_grib_messages, monkeypatch):
    monkeypatch.setenv("FDB5_CONFIG_FILE", str(empty_fdb_setup))

    fdb = FDB(app_config={"useSubToc": True})
    fdb.archive(build_grib_messages.read_bytes())
    fdb.flush()

    root = yaml.safe_load(empty_fdb_setup.read_text())["spaces"][0]["roots"][0]["path"]
    toc_paths = pathlib.Path(root).rglob("toc*")
    assert any(toc_path.name != "toc" for toc_path in toc_paths)
    print(fdb.config())


def test_fdb_print():
    fdb = FDB()

    assert fdb
    print(fdb)


def test_fdb_context():
    with FDB() as fdb:
        assert fdb
        print(fdb)
