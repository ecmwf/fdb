.. _fdb-support-matrix:

FDB support matrix
==================

The columns refer to the top-level ``type`` in the client
:doc:`configuration <config-schema>`. **Local** assumes a TOC backend.
✅ means supported and ❌ means unavailable through that frontend. **Select**
forwards supported operations to matching lanes: each visited lane must also
support the operation (for example, purge works with local TOC lanes, but not
a matching remote lane). **Remote** assumes a compatible FDB server. Support
does not override read-only access or disabled operations.

API operations
--------------

These are the operations on the C++ ``fdb5::FDB`` handle. The same support
applies to the operations exposed by the C API: ``fdb_archive`` and
``fdb_archive_multiple``, ``fdb_flush``, ``fdb_list``, ``fdb_retrieve``,
``fdb_wipe``, and ``fdb_purge``. See the :doc:`API reference <api>` for
signatures and usage.

.. list-table::
   :header-rows: 1
   :widths: 64 12 12 12

   * - Operation
     - Local
     - Select
     - Remote
   * - :cpp:func:`archive() <fdb5::FDB::archive>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`flush() <fdb5::FDB::flush>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`registerArchiveCallback() <fdb5::FDB::registerArchiveCallback>`,
       :cpp:func:`registerFlushCallback() <fdb5::FDB::registerFlushCallback>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`inspect() <fdb5::FDB::inspect>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`retrieve() <fdb5::FDB::retrieve>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`read() <fdb5::FDB::read>` from a URI or list iterator
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`list() <fdb5::FDB::list>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`axes() <fdb5::FDB::axes>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`axesIterator() <fdb5::FDB::axesIterator>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`stats(request) <StatsIterator fdb5::FDB::stats(const FDBToolRequest &request)>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`wipe() <fdb5::FDB::wipe>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`name() <fdb5::FDB::name>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`config() <fdb5::FDB::config>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`dirty() <fdb5::FDB::dirty>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`enabled() <fdb5::FDB::enabled>`
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`stats() <FDBStats fdb5::FDB::stats() const>` (handle query)
     - ✅
     - ✅
     - ✅
   * - :cpp:func:`dump() <fdb5::FDB::dump>`
     - ✅
     - ✅
     - ❌
   * - :cpp:func:`status() <fdb5::FDB::status>`
     - ✅
     - ✅
     - ❌
   * - :cpp:func:`control() <fdb5::FDB::control>`
     - ✅
     - ✅
     - ❌
   * - :cpp:func:`purge() <fdb5::FDB::purge>`
     - ✅
     - ✅
     - ❌
   * - :cpp:func:`move() <fdb5::FDB::move>`
     - ✅
     - ❌
     - ❌
   * - :cpp:func:`reindex() <fdb5::FDB::reindex>`
     - ✅
     - ❌
     - ❌

``read()`` uses the supplied field locations as-is; it does not route a
request or make an inaccessible location readable. ``enabled()`` and the
no-argument ``stats()`` report on the handle, not on all databases or lanes.

Command-line tools
------------------

This table covers client and database maintenance commands, not server
administration. Some commands are only available with certain build options.

Tools that require direct local TOC access are marked ❌ for Select and
Remote. To use them on a database behind those frontends, supply a local
maintenance config with access to the underlying TOC.

.. list-table::
   :header-rows: 1
   :widths: 64 12 12 12

   * - Tool or mode
     - Local
     - Select
     - Remote
   * - :doc:`fdb list <../cli_tools/list>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb read <../cli_tools/read>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb write <../cli_tools/write>`
     - ✅
     - ✅
     - ✅
   * - :doc:`grib2fdb5 <../cli_tools/grib2fdb>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb inspect <../cli_tools/inspect>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb axes <../cli_tools/axes>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb stats <../cli_tools/fdb-stats>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb wipe <../cli_tools/wipe>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb compare <../cli_tools/compare>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb copy <../cli_tools/copy>` (either endpoint)
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb hammer <../cli_tools/hammer>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb patch <../cli_tools/patch>`
     - ✅
     - ✅
     - ✅
   * - :doc:`fdb dump <../cli_tools/dump>`
     - ✅
     - ✅
     - ❌
   * - :doc:`fdb purge <../cli_tools/purge>`
     - ✅
     - ✅
     - ❌
   * - :doc:`fdb where <../cli_tools/where>`
     - ✅
     - ✅
     - ❌
   * - :doc:`fdb status <../cli_tools/status>`
     - ✅
     - ✅
     - ❌
   * - :doc:`fdb lock <../cli_tools/lock>`
     - ✅
     - ✅
     - ❌
   * - :doc:`fdb unlock <../cli_tools/unlock>`
     - ✅
     - ✅
     - ❌
   * - :doc:`fdb move <../cli_tools/move>`
     - ✅
     - ❌
     - ❌
   * - :doc:`fdb reindex <../cli_tools/reindex>`
     - ✅
     - ❌
     - ❌
   * - :doc:`fdb hide <../cli_tools/hide>`
     - ✅
     - ❌
     - ❌
   * - :doc:`fdb overlay <../cli_tools/overlay>`
     - ✅
     - ❌
     - ❌
   * - :doc:`fdb root <../cli_tools/root>`
     - ✅
     - ❌
     - ❌

The ``fdb reindex`` row reflects the less-supported **sink** (which writes
index entries): the source may be Select or Remote, but the sink must be local.
Reindex does not copy data; source field locations must remain readable from
the resulting catalogue. With ``fdb patch --config``,
the option selects the source; the destination uses the default FDB
configuration (including environment overrides).

:doc:`fdb info <../cli_tools/info>` and :doc:`fdb schema <../cli_tools/schema>`
report client configuration or read local files; they do not query remote
servers or enumerate Select lanes. The TOC tools
:doc:`fdb dump-index <../cli_tools/dump-index>`,
:doc:`fdb dump-toc <../cli_tools/dump-toc>` and
:doc:`fdb reconsolidate-toc <../cli_tools/reconsolidate-toc>` require direct
access to the specified files or database path, regardless of how clients
normally reach the database.
