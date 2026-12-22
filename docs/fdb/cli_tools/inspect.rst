fdb inspect
===========

Look up exact field locations without reading the GRIB bytes. In contrast
to :doc:`list`, provide a **complete field request** (including optional
dataset defaults such as ``domain`` when present in the archive). An
underspecified request may return no results.

Usage
-----

.. code-block:: text

   fdb inspect [--output] [--parallel=N] [--config=config.yaml] request

Without ``--output`` the tool prints only the number of requests and matched
elements. Unlike most request-based tools, ``fdb inspect`` has no minimum
keys.

Options
-------

+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--output``                           | Print each matching field, with its location and index timestamp                                                    |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--parallel=integer``                 | Number of requests to inspect concurrently (default 1)                                                              |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--raw``                              | | Don't apply (contextual) expansion and checking on requests.                                                      |
|                                        | | Keys and values passed must match those used internally to the FDB exactly.                                       |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--ignore-errors``                    | Ignore errors (report them as warnings) and continue processing wherever possible                                   |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--ignore-no-data``                   | Not finding any data is not an error                                                                                |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--all``                              | **(Debug and testing only)** Visit all FDB databases                                                                |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+
| ``--config=string``                    | FDB configuration filename                                                                                          |
+----------------------------------------+---------------------------------------------------------------------------------------------------------------------+

Example
-------

.. code-block:: console

   $ fdb-inspect --output class=od,expver=0001,stream=oper,date=20230508,time=1200,domain=g,type=fc,levtype=pl,step=1,levelist=500,param=130
   Number of requests: 1
   {class=od,expver=0001,stream=oper,date=20230508,time=1200,domain=g}{type=fc,levtype=pl}{levelist=500,param=130,step=1}, TocFieldLocation[uri=URI[scheme=file,name=.../fc:pl.<generated>.data],offset=0,length=660,remapKey={}], timestamp=<timestamp>
   Number of elements: 1

Paths, offsets and timestamps depend on the archive. For a broader search,
use :doc:`list` with ``--location`` instead.
