# SPDX-FileCopyrightText: 2025- European Centre for Medium-Range Weather Forecasts (ECMWF)
# SPDX-License-Identifier: Apache-2.0

"""Import-time behaviour of pyfdb when no FDB configuration is available."""

import os
import subprocess
import sys

# Findlibs sources that could locate libfdb5 without the env vars; disabling
# them makes the lookup fail deterministically, regardless of the machine.
_FINDLIBS_SOURCES = (
    "PACKAGE",
    "PYTHON",
    "CONFIG_PATHS",
    "LD_PATH",
    "SYS",
    "CTYPES_UTIL",
)


def test_missing_fdb_configuration_names_the_lookup(tmp_path) -> None:
    """Unsetting FDB5_DIR/FDB5_HOME must surface findlibs' lookup error verbatim.

    findlibs.load("fdb5") raises ModuleNotFoundError when nothing supplies the
    library. The bindings wrapper must not catch that and rebrand it as a
    broken compiled extension: the extension was never the problem, the
    missing configuration was.
    """
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("FDB5_", "FDB_", "FINDLIBS_DISABLE_HOME"))
    }
    for source in _FINDLIBS_SOURCES:
        env[f"FINDLIBS_DISABLE_{source}"] = "yes"

    result = subprocess.run(
        [sys.executable, "-c", "import pyfdb"],
        env=env,
        capture_output=True,
        text=True,
        cwd=tmp_path,
    )

    assert result.returncode != 0, "importing pyfdb unexpectedly succeeded without a configuration"
    # findlibs' own error names the failed lookup ...
    assert "unable to find" in result.stderr, result.stderr
    # ... and the compiled-extension message does not shadow it.
    assert "_pyfdb_bindings" not in result.stderr, result.stderr
