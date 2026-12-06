fdb hide
========

Hide the existing contents of a local TOC FDB database without deleting its
GRIB or index files. This is useful when a bad cycle needs to be rerun under
the same key while preserving the original files for diagnostics.

``fdb-hide --doit`` appends a ``TOC_CLEAR`` record with path ``*``. It masks
index and subtoc entries already present in the TOC, not entries written
later. ``fdb-list --full`` still does not show the hidden fields, and normal
retrieval no longer returns them. ``fdb-dump-toc`` shows the clear record.
There is no matching ``unhide`` command. Hiding is also not a retention
mechanism: a later full ``fdb-wipe`` can delete the hidden files.

Usage
-----

.. code-block:: text

   fdb hide [--config=<filename>] [--doit] <DB request>

Without ``--doit``, the tool prints the databases it would affect without
writing a mask. With ``--doit``, it applies the mask to each database key the
argument expands to, one at a time.

.. warning::

   Use a fully specified database key and preview it first. A slash-separated
   date or time list can expand to several databases; it is not an all-or-nothing
   operation. Field selectors such as ``step`` or ``param`` do not narrow the
   mask: ``fdb-hide ... ,step=0`` can hide **every step** in that database.

If the database contains an overlay, hiding the target masks the mounted
entries too. It does not hide the source database. To detach only a specific
link instead of masking the entire target, use :doc:`fdb overlay --remove <overlay>`.
With SelectFDB, use the local config for the lane that owns the database;
see :doc:`select-maintenance`.

Runnable examples
-----------------

:download:`maintenance-demo.sh <maintenance-demo.sh>` builds a disposable FDB
from a synthetic GRIB field. With the FDB and ecCodes command-line tools on
``PATH``, run from the bundle root:

.. code-block:: bash

   export PATH="$PWD/build/bin:$PATH"
   bash fdb5/docs/fdb/cli_tools/maintenance-demo.sh hide eccodes/samples/regular_ll_sfc_grib1.tmpl

The script prints the sandbox path and leaves the configs, files and results
there for inspection. It demonstrates:

1. **Preview scope.** Request two dates and see both in the preview, with
   listings unchanged.
2. **Hide one cycle.** Apply the mask to just one database. The example
   includes ``step=0`` to demonstrate that step 3 disappears as well. A
   retrieval returns no field, the other date remains visible, and checksums
   confirm that the original data and index files are unchanged.
3. **Rerun the cycle.** Archive a replacement for step 0 with ``fdb-write``.
   Retrieval returns the new field; step 3 stays hidden. A ``fdb-wipe`` dry
   run lists both the old and new files as eligible to be deleted.
