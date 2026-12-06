fdb move
========

Move one local TOC FDB database between storage roots without changing its
MARS key or GRIB headers. Use this for a physical migration, for example from
fast storage to capacity storage. It is not a way to rebadge an experiment.

.. warning::

   There is no dry-run mode. **Without ``--keep``, the source is removed after
   copying.** ``--keep`` preserves the source files but does not leave the
   source unchanged: move locks it against archive and wipe, and permits the
   same database key to exist at both roots. A failed move can also leave
   those controls in place. Check ``fdb-status`` on the source and verify the
   destination before changing locks or retiring either copy.

Usage
-----

.. code-block:: text

   fdb move --dest=<destination-root> [--keep] [--delay=<seconds>] [--threads=<n>] <DB request>

Supply a single request that identifies exactly one existing database and
has a single value for every key. The destination must be a configured,
wipe-enabled root for that key. The target database directory must not already
exist. The source and destination can be in one local maintenance config even
if the client configurations differ. See :doc:`select-maintenance` if clients
use SelectFDB.

Options
-------

.. program:: fdb move

.. option:: --dest=root

   Destination root, not the database directory itself. It must allow wiping
   in the config, but new archival can be disabled there.

.. option:: --keep

   Do not remove the source. It remains readable, but locked against archival
   and wipe. Check each copy with a config that points only at its root when
   validating a migration.

.. option:: --delay=seconds

   Without ``--keep``, the source's main TOC is removed after the copy and
   **before** the delay. The delay postpones cleanup of the remaining source
   files, not removal of the source from catalogue discovery. The default is
   zero. Ignored with ``--keep``.

.. option:: --threads=n

   Number of concurrent file-copy threads in local mode (default one).
   ``--transport`` selects a distributed transport where supported.

.. option:: --config=filename

   FDB configuration for locating the source and authorising the destination.
   The standard visit-tool options such as ``--raw`` also apply, but neither
   ``--all`` nor multiple requests can be used to move multiple databases.

What gets copied
----------------

The local move locks the source, schedules copies of data, indexes, subtocs,
schema and recognised auxiliary files, then publishes the destination's main
TOC after the other copies finish. Source cleanup follows unless ``--keep``
was specified. The file store recognises ``.gribjump`` as an auxiliary suffix
by default; ``FDB_AUX_EXTENSIONS`` can set the list explicitly. Do not treat
move as a recursive copy of arbitrary files in the database directory.

Overlay links use an absolute source TOC path. Moving the source of a live
:doc:`overlay <overlay>` does not update that link. In the demo, the source is
readable at the new root, but an overlay pointing at the removed path logs a
warning and returns no field. Moving a database that contains a link does not
materialize that link's data either.

Runnable examples
-----------------

:download:`maintenance-demo.sh <maintenance-demo.sh>` builds a disposable FDB
from a synthetic GRIB field. With the FDB and ecCodes command-line tools on
``PATH``, run from the bundle root:

.. code-block:: bash

   export PATH="$PWD/build/bin:$PATH"
   bash fdb5/docs/fdb/cli_tools/maintenance-demo.sh move eccodes/samples/regular_ll_sfc_grib1.tmpl

The script prints the sandbox path and leaves the configs, files and results
there for inspection. It demonstrates:

1. **Copy and keep.** Move a cycle from ``hot`` to ``cold`` with ``--keep``.
   ``fdb-status`` shows two locations and the source locks. Compare reads from
   each root and verify an auxiliary file followed the data.
2. **Move and remove.** Move another cycle without ``--keep``. Its original
   TOC disappears, but the same request retrieves identical GRIB from the
   destination. ``fdb-list --location`` confirms the new path.
3. **Check a failed migration.** Attempt to move a third cycle to a root not
   allowed by the config. The command fails, but ``fdb-status`` still reports
   archive and wipe locks on the source. Do not assume failure rolled back
   administrative changes.
