fdb unlock
==========

Re-enable operations previously disabled by :doc:`lock` on matching FDB
databases. This does not remove any GRIB fields.

Usage
-----

.. code-block:: text

   fdb unlock [--archive] [--retrieve] [--list] [--wipe] request

At least one operation flag is required. Use the same database request and
operation flags as for ``fdb lock``.

Options
-------

+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--archive``                          | Unlock archiving into the matching databases                                                                        |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--retrieve``                         | Unlock retrieving from the matching databases                                                                       |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--list``                             | Unlock listing the matching databases                                                                               |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--wipe``                             | Unlock wiping the matching databases                                                                                |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--minimum-keys=string,string``       | | Default is ``class,expver,stream,date,time``                                                                      |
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
| ``--config=string``                    | FDB configuration filename                                                                                          |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+

Example
-------

.. code-block:: console

   $ fdb-unlock --archive class=od,expver=0001,stream=oper,date=20230508,time=1200
   Database: {class=od,expver=0001,stream=oper,date=20230508,time=1200,domain=g}
     location: .../root/od:0001:oper:20230508:1200:g

The ``archive: LOCKED`` line no longer appears. Verify with :doc:`status` if
needed. Unlocking archival does not affect a separate retrieve/list/wipe
lock.
