# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

- `app_config` can be used without `config`; the system configuration is then located by the automated lookup (`FDB5_CONFIG`, `FDB5_CONFIG_FILE`, `$FDB_HOME/etc/fdb/...`). `app_config` never substitutes the system configuration.

## [5.26.0] - 2026-12-04

- PyFDB: `fdb.touch()` interface; `user config` renamed to `app config`, kept on env expansion.

## [5.25.3] - 2026-11-06

- No PyFDB-specific changes.

## [5.25.2] - 2026-11-03

- PyFDB: SPDX headers; pybind11 source cleanup (pragma once, nested namespaces).

## [5.25.1] - 2026-11-03

- PyFDB: SPDX headers.

## [5.25.0] - 2026-10-14

- PyFDB test fixes.

## [5.24.0] - 2026-10-08

- PyFDB restructuring, dropping the chunked_data_view dependency.

## [5.23.5] - 2026-09-15

- No PyFDB-specific changes.

## [5.23.4] - 2026-09-10

- No PyFDB-specific changes.

## [5.23.3] - 2026-09-08

- No PyFDB-specific changes.

## [5.23.2] - 2026-09-08

- No PyFDB-specific changes.

## [5.23.1] - 2026-09-03

- PyFDB: GIL release around blocking pybind11 calls.

## [5.23.0] - 2026-08-14

- No PyFDB-specific changes.

## [5.22.3] - 2026-08-13

- PyFDB: runtime version check between pyfdb and libfdb5.

## [5.22.2] - 2026-08-05

- No PyFDB-specific changes.

## [5.22.1] - 2026-07-24

- No PyFDB-specific changes.

## [5.22.0] - 2026-07-15

- PyFDB: `python -m pyfdb` dependency diagnostics; library version reporting.

## [5.21.4] - 2026-05-21

- No PyFDB-specific changes.

## [5.21.3] - 2026-05-07

- PyFDB wheel: README copied at build time.

## [5.21.2] - 2026-05-04

- No PyFDB-specific changes.

## [5.21.1] - 2026-04-20

- PyFDB: ListElement key accessors, DataHandle error handling, wheel packaging, documentation fixes.

## [5.21.0] - 2026-03-26

- PyFDB test suite consolidation; findlibs packaging fix.

## [5.20.1] - 2026-03-11

- No PyFDB-specific changes.

## [5.20.0] - 2026-03-09

- Initial release of the pybind11-based PyFDB.
