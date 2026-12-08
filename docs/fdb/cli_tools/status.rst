fdb status
==========

Show the location and operational status of matching FDB databases, including
any locks, last-read and last-write timestamps (when recorded). This tool
does not change the database.

Usage
-----

.. code-block:: text

   fdb status [--config=config.yaml] class=od,expver=0001[,stream=...,date=...,time=...]

A more specific request avoids inspecting unrelated databases.

Options
-------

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
| ``--config=string``                    | FDB configuration filename                                                                                          |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+

Example
-------

.. code-block:: console

   $ fdb-status class=od,expver=0001,stream=oper,date=20230508,time=1200
   Database: {class=od,expver=0001,stream=oper,date=20230508,time=1200,domain=g}
     location: .../root/od:0001:oper:20230508:1200:g

If archive operations are locked, the output also includes
``archive: LOCKED``. Use :doc:`lock` and :doc:`unlock` to change this state.
