Building the Rust Crates
========================

.. code-block:: bash

   cargo add ecmwf-fdb metkit eckit
   cargo build

This builds the FDB, metkit, eckit and ecCodes from source as part of
``cargo build`` (the ``vendored`` feature, on by default). It needs Rust
1.90 or later, a C++17 compiler, CMake, git and Python 3. The first build
also needs
network access, to download ecbuild and the releases matching the crate
versions. When the crate comes from a checkout of the fdb repository, as a
path or git dependency, the C++ sources of that checkout are compiled
instead.

To link an installed FDB, switch the crates to the ``system`` feature and
point CMake at the installations: ``CMAKE_PREFIX_PATH`` with the
colon-separated install prefixes or ``fdb5_DIR``, ``metkit_DIR``,
``eckit_DIR`` and ``eccodes_DIR`` with one prefix each. The names follow
the spelling of the CMake package, ``fdb5`` for the FDB, so neither
``FDB_DIR`` nor ``fdb_DIR`` is picked up.

.. code-block:: bash

   cargo add ecmwf-fdb --no-default-features --features system,grib,tocfdb,fdb-remote
   cargo add metkit --no-default-features --features system,grib,bufr
   cargo add eckit --no-default-features --features system
   CMAKE_PREFIX_PATH=/opt/fdb:/opt/metkit:/opt/eckit:/opt/eccodes cargo build

The installed ecCodes must be built with ``ENABLE_ECCODES_THREADS=ON``.

Use ``system`` when the program must share one installation with other
software, for example on the HPC or in a bundle build and ``vendored`` for a
self-contained build. The build script accepts an installed FDB of 5.10.0 or
later.

The shared libraries of a vendored build are found at run time through
rpath entries on the binary. An application adds them from its build
script:

.. code-block:: toml

   [build-dependencies]
   bindman-utils = "0.2"

.. code-block:: rust

   // build.rs
   fn main() {
       bindman_utils::emit_rpaths();
   }

Running the Examples
--------------------

The programs quoted in :doc:`usage` are examples of the ``ecmwf-fdb``
crate, in ``rust/crates/ecmwf-fdb/examples``. From a checkout of the
repository:

.. code-block:: bash

   cd rust
   cargo run -p ecmwf-fdb --example quickstart
   cargo run -p ecmwf-fdb --example list

Cargo Features
--------------

Besides ``vendored`` and ``system``, the ``ecmwf-fdb`` crate has four
features of its own, all on by default:

``grib``
   GRIB support in the FDB, metkit and ecCodes: the FDB reads the key of a
   GRIB message from the message itself.

``tocfdb``
   The TOC backend, the file-system store a local FDB writes to.

``fdb-remote``
   The client side of a remote FDB, for a configuration of ``type: remote``.

``memfs``
   The ecCodes definition files embedded in ``libeccodes``, so a binary
   needs no ``eccodes_resources`` directory next to it.

``ecmwf-fdb-sys`` exposes the remaining CMake options of the FDB as
features, so a vendored build can be configured from ``Cargo.toml``. A
feature switches on the ``ENABLE_*`` option of the same name.

.. list-table::
   :widths: 25 15 60
   :header-rows: 1

   * - Feature
     - Default
     - Effect
   * - ``radosfdb``
     - off
     - The Ceph RADOS store; needs RADOS
   * - ``lustre``
     - off
     - Lustre file striping; needs the Lustre API
   * - ``daosfdb``
     - off
     - The DAOS store; needs DAOS
   * - ``daos-admin``
     - off
     - DAOS pool management; needs DAOS
   * - ``dummy-daos``
     - off
     - DAOS emulated on the file system
   * - ``experimental``
     - off
     - Experimental upstream features
   * - ``sandbox``
     - off
     - Sandbox builds

To switch one on, add ``ecmwf-fdb-sys`` as a dependency next to
``ecmwf-fdb`` and enable the feature there:

.. code-block:: bash

   cargo add ecmwf-fdb
   cargo add ecmwf-fdb-sys --features radosfdb
