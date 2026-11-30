fdb lock
========

Disable selected operations on matching FDB **databases** (not individual
fields). Use this only when you intend to change the database's operational
state. :doc:`status` displays the result; :doc:`unlock` reverses it.

Usage
-----

.. code-block:: text

   fdb lock [--archive] [--retrieve] [--list] [--wipe] request

At least one operation flag is required; multiple flags can be combined. A
lock on one operation does not automatically lock the others.

Options
-------

+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--archive``                          | Lock archiving into the matching databases                                                                          |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--retrieve``                         | Lock retrieving from the matching databases                                                                         |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--list``                             | Lock listing the matching databases                                                                                 |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--wipe``                             | Lock wiping the matching databases                                                                                  |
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

   $ fdb-lock --archive class=od,expver=0001,stream=oper,date=20230508,time=1200
   Database: {class=od,expver=0001,stream=oper,date=20230508,time=1200,domain=g}
     location: .../root/od:0001:oper:20230508:1200:g
     archive: LOCKED

This prevents new archives into the selected database but does not stop
listing or retrieval. Re-enable archival with :doc:`unlock` before continuing
the tutorial. For the request syntax and other safeguards, see :doc:`wipe`.
