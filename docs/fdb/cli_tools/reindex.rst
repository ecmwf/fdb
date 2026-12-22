fdb reindex
===========

Rebuild index entries in a destination FDB from fields listed in a source FDB.
**No GRIB data is copied:** the new entries point to the source field
locations. Keep those data files accessible to readers of the destination.
Only the current (unmasked) entry for each key is listed from the source.

Usage
-----

.. code-block:: text

   fdb reindex --source-config=source.yaml --sink-config=sink.yaml [request ...]

Both configuration paths are required; this tool does not use ``--config``.
A request limits the fields to reindex. The source may be a Select or Remote
FDB, but the sink must support writing index entries (normally a local FDB).

Options
-------

+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--source-config=string``             | **Required.** FDB configuration of the source; this FDB is listed                                                   |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--sink-config=string``               | **Required.** FDB configuration of the sink; index entries are written to this FDB                                  |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--porcelain``                        | Accepted, but has no effect: reindexing prints nothing on success                                                   |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--minimum-keys=string,string``       | | Default is ``class,expver``                                                                                       |
|                                        | | Define the minimum set of keys that must be specified. This prevents inadvertently exploring the entire FDB.      |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--raw``                              | | Don't apply (contextual) expansion and checking on requests.                                                      |
|                                        | | Keys and values passed must match those used internally to the FDB exactly.                                       |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--ignore-errors``                    | Ignore errors (report them as warnings) and continue processing wherever possible                                   |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--ignore-no-data``                   | Not finding any data is not an error                                                                                |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--all``                              | | **(Debug and testing only)** Visit all FDB databases                                                              |
|                                        | | Requires ``--minimum-keys=''``                                                                                    |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+

Example
-------

Assuming both configurations have a compatible schema, existing writable
roots, and access to the source data locations:

.. code-block:: console

   $ fdb-reindex --source-config=source.yaml --sink-config=sink.yaml class=od,expver=0001,date=20230508
   # No output on success.
   $ fdb-list --config=sink.yaml --porcelain class=od,expver=0001,date=20230508
   {class=od,expver=0001,stream=oper,date=20230508,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=130}
   ...

This is not a migration of the GRIB bytes: removing the source data after
reindexing would make the destination entries unreadable. To copy fields
instead, use :doc:`copy`.
