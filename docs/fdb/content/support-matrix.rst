.. _fdb-support-matrix:

FDB support matrix
==================

The columns refer to the top-level ``type`` in the client
:doc:`configuration <config-schema>`. **Local** assumes a TOC backend.
For **Select**, *Via lanes* means the operation is routed to the configured
lanes and requires support from each lane it uses. For example, ``purge``
works through Select with local TOC lanes, but not on a matching remote lane.
**Remote** assumes a compatible FDB server. Support does not override
configuration restrictions such as read-only access or disabled operations.

API operations
--------------

These are the operations on the C++ ``fdb5::FDB`` handle. The same support
applies to the operations exposed by the C API: ``fdb_archive`` and
``fdb_archive_multiple``, ``fdb_flush``, ``fdb_list``, ``fdb_retrieve``,
``fdb_wipe``, and ``fdb_purge``. See the :doc:`API reference <api>` for
signatures and usage.

.. list-table::
   :header-rows: 1

   * - Operation
     - Local
     - Select
     - Remote
   * - ``archive()``, ``flush()``, archive and flush callbacks
     - Yes
     - Via lanes
     - Yes
   * - ``inspect()``, ``retrieve()``
     - Yes
     - Via lanes
     - Yes
   * - ``read()`` from a URI or list iterator
     - Yes
     - Yes
     - Yes
   * - ``list()``
     - Yes
     - Via lanes
     - Yes
   * - ``axes()``, ``axesIterator()``
     - Yes
     - Via lanes
     - Yes
   * - ``stats(request)``
     - Yes
     - Via lanes
     - Yes
   * - ``wipe()``
     - Yes
     - Via lanes
     - Yes
   * - ``dump()``, ``status()``, ``control()``, ``purge()``
     - Yes
     - Via lanes
     - No
   * - ``move()``, ``reindex()``
     - Yes
     - No
     - No
   * - Handle queries: ``name()``, ``config()``, ``dirty()``, ``enabled()``, ``stats()``
     - Yes
     - Yes
     - Yes

``read()`` uses the supplied field locations as-is; it does not route a
request or make an inaccessible location readable. ``enabled()`` and the
no-argument ``stats()`` report on the handle, not on all databases or lanes.

Command-line tools
------------------

This table covers client and database maintenance commands, not server
administration. Some commands are only available with certain build options.

*Local config only* means the tool accesses a local TOC catalogue directly,
without Select routing or a remote API call. For a database behind Select or
Remote, use a local maintenance config where the underlying TOC is accessible.

.. list-table::
   :header-rows: 1

   * - Tool or mode
     - Local
     - Select
     - Remote
   * - :doc:`fdb write <../cli_tools/write>`, :doc:`grib2fdb5 <../cli_tools/grib2fdb>`
     - Yes
     - Via lanes
     - Yes
   * - :doc:`fdb list <../cli_tools/list>`, :doc:`fdb read <../cli_tools/read>`, ``fdb inspect``, ``fdb axes``
     - Yes
     - Via lanes
     - Yes
   * - :doc:`fdb compare <../cli_tools/compare>`, ``fdb copy`` (either endpoint)
     - Yes
     - Via lanes
     - Yes
   * - :doc:`fdb hammer <../cli_tools/hammer>`, :doc:`fdb patch <../cli_tools/patch>`
     - Yes
     - Via lanes
     - Yes
   * - :doc:`fdb stats <../cli_tools/fdb-stats>`, :doc:`fdb wipe <../cli_tools/wipe>`
     - Yes
     - Via lanes
     - Yes
   * - :doc:`fdb dump <../cli_tools/dump>`, :doc:`fdb purge <../cli_tools/purge>`
     - Yes
     - Via lanes
     - No
   * - :doc:`fdb where <../cli_tools/where>`, ``fdb status``, ``fdb lock``, ``fdb unlock``
     - Yes
     - Via lanes
     - No
   * - :doc:`fdb move <../cli_tools/move>`
     - Yes
     - No
     - No
   * - ``fdb reindex`` source (list existing locations)
     - Yes
     - Via lanes
     - Yes
   * - ``fdb reindex`` sink (write new index entries)
     - Yes
     - No
     - No
   * - :doc:`fdb hide <../cli_tools/hide>`, :doc:`fdb overlay <../cli_tools/overlay>`, :doc:`fdb root <../cli_tools/root>`
     - Yes
     - Local config only
     - Local config only

``fdb reindex`` does not copy data: the locations listed by the source must
remain readable from the resulting catalogue. With ``fdb patch --config``,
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

For examples of moving, hiding, or rebadging data behind a Select config,
see :doc:`Maintaining SelectFDB lanes <../cli_tools/select-maintenance>`.
