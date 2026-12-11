fdb axes
========

Show the available values (axes) of FDB keys matching a request, without
listing every individual field. Compare with :doc:`list` for per-field output.

Usage
-----

.. code-block:: text

   fdb axes [--level=1|2|3] [--json] [--config=config.yaml] request

Options
-------

+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--level=integer``                    | Number of schema levels to explore [1-3] (default 3)                                                                |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--json``                             | Output the axes in JSON form                                                                                        |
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

   $ fdb-axes class=od,expver=0001,stream=oper,date=20230508,time=1200
   IndexAxis[axis={class=(od),date=(20230508),domain=(g),expver=(0001),levelist=(,500),levtype=(pl,sfc),param=(130,131),step=(1),stream=(oper),time=(1200),type=(fc)}]

Here the empty ``levelist`` value is for surface fields. With ``--json`` the
same values appear as arrays keyed by keyword names.
