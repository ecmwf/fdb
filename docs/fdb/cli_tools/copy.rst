fdb copy
========

Copy fields from one FDB into another. Unlike :doc:`reindex`, this reads and
archives the GRIB messages, so the destination owns its own field data.

Usage
-----

.. code-block:: text

   fdb copy --source=source.yaml --target=target.yaml [options] requests.mars
   fdb copy --source=source.yaml --target=target.yaml --from-list [options] class=od,expver=0001

``--source`` and ``--target`` are required configuration files. Without
``--from-list``, the positional arguments are **files** containing MARS
requests. With ``--from-list``, they are partial FDB list requests and are
subject to the usual minimum keys (``class,expver`` by default).

Options
-------

+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--source=string``                    | **Required.** FDB configuration to read from                                                                        |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--target=string``                    | **Required.** FDB configuration to write to                                                                         |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--from-list``                        | Interpret the arguments as partial list requests, rather than request files                                         |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--modifiers=string``                 | | Comma-separated key=value changes applied to each copied message, e.g. ``expver=0042``                            |
|                                        | | The modifier keys must also be present in the supplied request                                                    |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--sort``                             | Sort fields according to their location in the source storage before reading                                        |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--verbose``                          | Print verbose output                                                                                                |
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

With separate source and target roots and compatible schemas:

.. code-block:: console

   $ fdb-copy --source=source.yaml --target=target.yaml --from-list class=od,expver=0001,date=20230508
   # No output on success unless --verbose is specified.
   $ fdb-list --config=target.yaml --porcelain class=od,expver=0001,date=20230508
   {class=od,expver=0001,stream=oper,date=20230508,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=130}
   ...

A destination rooted at the same physical files as the source is not an
independent copy.
