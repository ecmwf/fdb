Simple FDB
##########

In this tutorial we walk through setting up a simple local FDB and show how
most of the FDB tools interact with it. We will write, read, list and wipe data,
and demonstrate several administrative and debugging tools.

Every command is shown together with its output, so you can follow the
tutorial without running anything. To try it yourself, download
:download:`simple-fdb.tar.gz <simple-fdb.tar.gz>` and unpack it:

.. code-block:: console

   $ tar -xzf simple-fdb.tar.gz
   $ cd simple-fdb
   $ ls
   config.yaml  data_step_1.grib  data_step_2.grib  request.mars  schema

It contains an FDB config file, schema, example GRIB data and MARS request
described below. Run every command from the ``simple-fdb`` director.
The FDB tool ``fdb`` and the ecCodes tools
(``grib_count`` and ``grib_ls``) must be on your ``PATH``.

Tools used
==========

This tutorial makes use of the following tools:

**FDB:**

- :doc:`fdb write <../cli_tools/write>` — archive GRIB files.
- :doc:`fdb list <../cli_tools/list>` — list fields.
- :doc:`fdb read <../cli_tools/read>` — retrieve fields.
- :doc:`fdb stats <../cli_tools/fdb-stats>` — report archive statistics.
- :doc:`fdb lock <../cli_tools/lock>` — disable an operation on a database.
- :doc:`fdb status <../cli_tools/status>` — check a database's locks.
- :doc:`fdb unlock <../cli_tools/unlock>` — re-enable an operation.
- :doc:`fdb dump <../cli_tools/dump>` — inspect databases by request.
- :doc:`fdb dump-toc <../cli_tools/dump-toc>` — inspect a TOC file.
- :doc:`fdb dump-index <../cli_tools/dump-index>` — inspect an index file.
- :doc:`fdb purge <../cli_tools/purge>` — remove duplicated data.
- :doc:`fdb wipe <../cli_tools/wipe>` — remove a database.
- :doc:`fdb overlay <../cli_tools/overlay>` — make a database visible under
  different keys.

**ecCodes:**

- ``grib_count`` — count GRIB messages.
- ``grib_ls`` — inspect GRIB metadata.

We will only cover some of the options for each tool.
Refer to each tool's :doc:`documentation page <../cli_tools/index>` for its full
set of options.

Each ``fdb <command>`` runs the corresponding ``fdb-<command>`` tool; see
:doc:`../cli_tools/fdb`.

Configuration and schema
========================

The supplied ``config.yaml`` stores data under ``./root`` using the local TOC
engine::

   type: local
   engine: toc
   schema: ./schema
   spaces:
     - handler: Default
       roots:
         - path: ./root

The ``schema`` file defines three levels of keys::

   param: Param;
   step: Step;
   date: Date;
   time: Time;
   expver: Expver;
   levelist: Double;

   [ class, expver, stream, date, time, domain?
     [ type, levtype
       [ step, levelist?, param ]]]

The outer keys identify a dataset (directory); the middle keys identify a
collocation (data file); the inner keys identify a field within that file.
For example, a 500 hPa field has dataset key
``{class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}``,
collocation key ``{type=fc,levtype=pl}``, and element key
``{step=1,levelist=500,param=130}``. ``levelist?`` is optional because surface
fields have no pressure level. For more on these rules, see
:doc:`../content/config-schema`.

The example data
================

``data_step_1.grib`` and ``data_step_2.grib`` contain eight GRIB
fields each. ``grib_ls`` shows their metadata (MARS keys):

.. code-block:: console

   $ grib_ls -m data_step_1.grib
   data_step_1.grib
   domain  levtype  date      time  step  param    class  type  stream  expver
   g       sfc      20261201  1200  1     167.128  od     fc    oper    xxxx
   g       sfc      20261201  1200  1     168.128  od     fc    oper    xxxx
   g       pl       20261201  1200  1     130.128  od     fc    oper    xxxx
   g       pl       20261201  1200  1     131.128  od     fc    oper    xxxx
   g       sfc      20261202  1200  1     167.128  od     fc    oper    xxxx
   g       sfc      20261202  1200  1     168.128  od     fc    oper    xxxx
   g       pl       20261202  1200  1     130.128  od     fc    oper    xxxx
   g       pl       20261202  1200  1     131.128  od     fc    oper    xxxx
   8 of 8 messages in data_step_1.grib

   8 of 8 total messages in 1 files

The fields vary by date (20261201 or 20261202), level type (surface or 500 hPa
pressure level ``pl``), and parameter: 2 m temperature and dewpoint (167 and
168) at the surface, and temperature and u-wind (130 and 131) at 500 hPa.
`data_step_2.grib`` holds the same eight combinations with step 2 instead of step 1. 

Writing data
============

Point the FDB tools at the tutorial configuration and create the root
directory:

.. code-block:: console

   $ export FDB_CONFIG_FILE="$PWD/config.yaml"
   $ mkdir root

Every later command in this shell uses this configuration. Archive the
step-1 fields, then the step-2 fields:

.. code-block:: console

   $ fdb write data_step_1.grib
   Processing data_step_1.grib

   $ fdb write data_step_2.grib
   Processing data_step_2.grib

``fdb write`` derives each field's FDB keys from the metadata of its GRIB
message, so the keys always match the data. To archive fields under
different values, for example a different experiment version, it can modify
the messages as it writes them (``fdb write --modifiers=expver=yyyy``); see
:doc:`../cli_tools/write`.

What writing creates
--------------------

``tree`` shows what the two writes created under the root (generated filename
suffixes vary):

.. code-block:: console

   $ tree root
   root
   ├── od:xxxx:oper:20261201:1200:g
   │   ├── fc:pl.<generated>.index
   │   ├── fc:pl.<generated>.data
   │   ├── fc:pl.<generated>.index
   │   ├── fc:pl.<generated>.data
   │   ├── fc:sfc.<generated>.index
   │   ├── fc:sfc.<generated>.data
   │   ├── fc:sfc.<generated>.index
   │   ├── fc:sfc.<generated>.data
   │   ├── schema
   │   └── toc
   └── od:xxxx:oper:20261202:1200:g
       ├── ...  # the same layout for the second date

   3 directories, 20 files

Writing a field places it in a **database**, one directory per dataset key
(here, one per date). The ``toc`` (table of contents) file records the database's
indexes, and ``schema`` is a copy of the schema used to write it. Within a
database, each write stores the fields of each **collocation** (``fc:pl`` and
``fc:sfc``) in a ``.data`` file holding the GRIB messages, with an ``.index``
file that maps each field's element key to its position in the data file. We
wrote twice, so each collocation has two index/data pairs: one from the
step-1 write and one from the step-2 write.

Listing data
============

``fdb list`` prints one line per field matching a request:

.. code-block:: console

   $ fdb list class=od,expver=xxxx
   Listing for request
   list,
           class=od,
           expver=xxxx

   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=2,param=167}
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=2,param=168}
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=2,levelist=500,param=130}
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=2,levelist=500,param=131}
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=168}
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=130}
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=131}
   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=sfc}{step=2,param=167}
   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=sfc}{step=2,param=168}
   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=pl}{step=2,levelist=500,param=130}
   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=pl}{step=2,levelist=500,param=131}
   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}
   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=168}
   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=130}
   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=131}

Each line is split into three
sets of braces, one for each level of the schema: the dataset, collocation and
element keys. There are 16 fields: two dates × two level types × two
parameters × two steps.

``--compact`` instead groups fields into datacubes:

.. code-block:: console

   $ fdb list --compact class=od,expver=xxxx
   Listing for request
   list,
           class=od,
           expver=xxxx

   class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g,type=fc,levtype=pl,levelist=500,param=130/131,step=2/1
   class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g,type=fc,levtype=sfc,param=167/168,step=2/1
   class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g,type=fc,levtype=pl,levelist=500,param=130/131,step=2/1
   class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g,type=fc,levtype=sfc,param=167/168,step=2/1
   Entries       : 16
   Total         : 10,560 (10.3125 Kbytes)

The ``/``-separated values combine parameters and steps, so four datacubes
describe all 16 fields.

We can see the location of each field on disk using ``--location``:

.. code-block:: console

   $ fdb list --location class=od,expver=xxxx
   Listing for request
   list,
           class=od,
           expver=xxxx

   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=2,param=167}, TocFieldLocation[uri=URI[scheme=file,name=.../root/od:xxxx:oper:20261201:1200:g/fc:sfc.<generated>.data],offset=0,length=660,remapKey={}]
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=2,param=168}, TocFieldLocation[uri=URI[scheme=file,name=.../root/od:xxxx:oper:20261201:1200:g/fc:sfc.<generated>.data],offset=660,length=660,remapKey={}]
   ...  # 14 more fields

These two fields are stored in the same data file, at offsets 0 and 660.

Reading data
============

``fdb read`` takes a file containing a MARS request, and a GRIB output path.
The included ``request.mars`` selects one date and pressure level, both
parameters and both steps:

.. code-block:: console

   $ cat request.mars
   retrieve,class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g,type=fc,levtype=pl,levelist=500,step=1/2,param=130/131

   $ fdb read request.mars retrieved.grib
   retrieve,class=od,type=fc,stream=oper,levtype=pl,date=20261201,time=1200,step=1/2,expver=xxxx,domain=g,levelist=500,param=130/131
   ...  # read and write rates

   $ grib_count retrieved.grib
   4

``grib_ls`` shows the four retrieved fields:

.. code-block:: console

   $ grib_ls -m retrieved.grib
   retrieved.grib
   domain  levtype  levelist  date      time  step  param    class  type  stream  expver
   g       pl       500       20261201  1200  1     130.128  od     fc    oper    xxxx
   g       pl       500       20261201  1200  1     131.128  od     fc    oper    xxxx
   g       pl       500       20261201  1200  2     130.128  od     fc    oper    xxxx
   g       pl       500       20261201  1200  2     131.128  od     fc    oper    xxxx
   4 of 4 messages in retrieved.grib

   4 of 4 total messages in 1 files

See :doc:`../cli_tools/read` for other ``fdb read`` options.

Duplicated data
===============

In FDB, data is never overwritten. If a new field is written with the same
key as an existing field, it masks the original field. By default, read and
list requests return the new field; the original can still be seen using
``fdb list --full`` or ``fdb list --only-duplicates``. Masked fields still
take up space until they are removed with ``fdb purge``, shown below.

Write the step-1 fields a second time:

.. code-block:: console

   $ fdb write data_step_1.grib
   Processing data_step_1.grib

Listing one of these fields shows a single, current location:

.. code-block:: console

   $ fdb list --location class=od,expver=xxxx,date=20261201,levtype=sfc,step=1,param=167
   Listing for request
   list,
           class=od,
           levtype=sfc,
           date=20261201,
           step=1,
           expver=xxxx,
           param=167

   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}, TocFieldLocation[uri=URI[scheme=file,name=.../root/od:xxxx:oper:20261201:1200:g/fc:sfc.<new>.data],offset=0,length=660,remapKey={}]

With ``--full``, the masked original appears too, in a different data file:

.. code-block:: console

   $ fdb list --full --location class=od,expver=xxxx,date=20261201,levtype=sfc,step=1,param=167
   Listing for request
   list,
           class=od,
           levtype=sfc,
           date=20261201,
           step=1,
           expver=xxxx,
           param=167

   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}, TocFieldLocation[uri=URI[scheme=file,name=.../root/od:xxxx:oper:20261201:1200:g/fc:sfc.<new>.data],offset=0,length=660,remapKey={}]
   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}, TocFieldLocation[uri=URI[scheme=file,name=.../root/od:xxxx:oper:20261201:1200:g/fc:sfc.<old>.data],offset=0,length=660,remapKey={}]

``--only-duplicates`` lists just the masked copies:

.. code-block:: console

   $ fdb list --only-duplicates --location class=od,expver=xxxx,date=20261201,levtype=sfc,step=1,param=167
   Listing for request
   list,
           class=od,
           levtype=sfc,
           date=20261201,
           step=1,
           expver=xxxx,
           param=167

   {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}, TocFieldLocation[uri=URI[scheme=file,name=.../root/od:xxxx:oper:20261201:1200:g/fc:sfc.<old>.data],offset=0,length=660,remapKey={}]

Across the whole archive, ``fdb list`` still returns 16 fields, while
``fdb list --full`` returns 24: the eight step-1 fields are each stored twice.
The ``fdb purge`` tool can be used to delete the masked data, which we will do
later in this tutorial.

Managing the FDB
================

Continue in the same shell, with ``FDB_CONFIG_FILE`` still set to the tutorial
configuration.

Statistics
----------

``fdb stats`` summarises the archive, including duplicated data:

.. code-block:: console

   $ fdb stats class=od,expver=xxxx

   Summary:
   ========

   Number of databases             : 2
   Fields                          : 24
   Size of fields                  : 15,840 (15.4688 Kbytes)
   Duplicated fields               : 8
   Size of duplicates              : 5,280 (5.15625 Kbytes)
   Reacheable fields               : 16
   ...  # sizes and counts of TOC, index and data files

The 24 stored fields include the eight masked copies; only 16 are reachable
through ordinary listing and retrieval. See :doc:`../cli_tools/fdb-stats` for the
remaining statistics.

Lock and unlock a database
--------------------------

``fdb lock`` disables operations on matching **databases**.
Prevent further archival into the 20261201 database:

.. code-block:: console

   $ fdb lock --archive class=od,expver=xxxx,stream=oper,date=20261201,time=1200
   Database: {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}
     location: .../root/od:xxxx:oper:20261201:1200:g
     archive: LOCKED

The lock is recorded as a file in the database directory:

.. code-block:: console
   :emphasize-lines: 3

   $ tree root/od:xxxx:oper:20261201:1200:g
   root/od:xxxx:oper:20261201:1200:g
   ├── archive.lock
   ├── fc:pl.<generated>.index
   ├── fc:pl.<generated>.data
   ├── ...  # the other index and data files
   ├── schema
   └── toc

   1 directory, 15 files

While the database is locked, writing to it fails:

.. code-block:: console

   $ fdb write data_step_1.grib
   Processing data_step_1.grib
   Exception: UserError: Database TocCatalogueWriter(.../root/od:xxxx:oper:20261201:1200:g) matched for archived is LOCKED against archiving ...
   ...  # the error is repeated, then fdb-write exits

``fdb write`` stops at the first field that belongs to the locked database.
Here that is the very first field in the file, so nothing is archived.

``fdb status`` reports the lock. Listing and retrieving remain available,
because only ``--archive`` was locked. ``fdb unlock`` restores archival and
removes the lock file:

.. code-block:: console

   $ fdb status class=od,expver=xxxx,stream=oper,date=20261201,time=1200
   Database: {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}
     location: .../root/od:xxxx:oper:20261201:1200:g
     archive: LOCKED

   $ fdb unlock --archive class=od,expver=xxxx,stream=oper,date=20261201,time=1200
   Database: {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}
     location: .../root/od:xxxx:oper:20261201:1200:g

Other lock identifiers include ``--list``, ``--retrieve`` and ``--wipe``; use
the corresponding ``fdb unlock`` option to re-enable them. See
:doc:`../cli_tools/lock`, :doc:`../cli_tools/status` and
:doc:`../cli_tools/unlock` for details.

Dump databases, a TOC and an index
----------------------------------

The dump tools can be used to check the contents of the toc and index files.
``fdb dump`` takes a request, like ``fdb list``, and prints the TOC records of
the matching databases. ``--simple`` prints one record per line:

.. code-block:: console

   $ fdb dump --simple class=od,expver=xxxx,date=20261201
   TOC_INIT  ... key: {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}, sub-toc: no
   TOC_INDEX ... path: fc:pl.<generated>.index, ... Key: {type=fc,levtype=pl}
   TOC_INDEX ... path: fc:sfc.<generated>.index, ... Key: {type=fc,levtype=sfc}
   ...  # further records from the later writes

The ``TOC_INIT`` record holds the dataset key, and each ``TOC_INDEX`` record
refers to an index file and its collocation key. Without ``--simple``,
``fdb dump`` also displays the data-file URIs and axes of each index.

To inspect a single file directly, ``fdb dump-toc`` takes the path of a TOC
file, and prints the same records:

.. code-block:: console

   $ fdb dump-toc root/od:xxxx:oper:20261201:1200:g/toc
   TOC_INIT  ... key: {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g}, sub-toc: no
   TOC_INDEX ... path: fc:pl.<generated>.index, ... Key: {type=fc,levtype=pl}
   ...  # further records

``fdb dump-index`` takes the path of an index file. Inspect one of the
pressure-level indexes, replacing ``<generated>`` with one of the generated
names in that directory:

.. code-block:: console

   $ fdb dump-index root/od:xxxx:oper:20261201:1200:g/fc:pl.<generated>.index
   Dumping contents of index file root/od:xxxx:oper:20261201:1200:g/fc:pl.<generated>.index
   TOC_INDEX ...
     Path: fc:pl.<generated>.index, offset: 0, type: BTreeIndex  Key: {type=fc,levtype=pl}
     Files:
       0   => URI[scheme=file,name=.../root/od:xxxx:oper:20261201:1200:g/fc:pl.<generated>.data]
     Axes:
       levelist
         500
       param
         130
         131
       step
         1

     Contents of index:
       Fingerprint: 1:500:130, location: FieldRefLocation(pathid=0,offset=0,length=660)
       Fingerprint: 1:500:131, location: FieldRefLocation(pathid=0,offset=660,length=660)

The index records its collocation key, its data file, the values present for
each element key (axes), and a fingerprint for each field giving its offset in
the data file. These are the locations reported by ``fdb list --location``.
The index you choose may hold step 2 instead of step 1. See
:doc:`../cli_tools/dump`, :doc:`../cli_tools/dump-toc` and
:doc:`../cli_tools/dump-index`.

Purge and wipe
==============

Finally, we remove data. ``fdb purge`` removes duplicated data, and
``fdb wipe`` removes whole databases. Both only report what they would delete,
unless ``--doit`` is given.

Purge duplicated data
---------------------

The 20261201 database holds four masked step-1 fields. ``fdb purge`` removes
index and data files that contain only masked fields:

.. code-block:: console

   $ fdb purge class=od,expver=xxxx,stream=oper,date=20261201,time=1200
   Purging for request
   ...  # index and data files that would be deleted
   Rerun command with --doit flag to delete unused files

   $ fdb purge --doit class=od,expver=xxxx,stream=oper,date=20261201,time=1200
   Purging for request
   ...  # Unlinking: .../fc:pl.<generated>.data (and other masked files)

   $ fdb stats class=od,expver=xxxx

   Summary:
   ========

   Number of databases             : 2
   Fields                          : 20
   Size of fields                  : 13,200 (12.8906 Kbytes)
   Duplicated fields               : 4
   Size of duplicates              : 2,640 (2.57812 Kbytes)
   Reacheable fields               : 16
   ...

Purging removed the four masked fields from the 20261201 database. The four
in the 20261202 database remain, as they were not selected.

Wipe a database
---------------

``fdb wipe`` deletes a whole database, including its current fields:

.. code-block:: console

   $ fdb wipe class=od,expver=xxxx,stream=oper,date=20261201,time=1200
   Wiping for request
   ...  # TOC, index and data files that would be deleted
   Rerun command with --doit flag to delete unused files

   $ fdb wipe --doit class=od,expver=xxxx,stream=oper,date=20261201,time=1200
   Wiping for request
   ...  # Unlinking: .../root/od:xxxx:oper:20261201:1200:g/toc (and other files)

   $ fdb list class=od,expver=xxxx
   Listing for request
   list,
           class=od,
           expver=xxxx

   {class=od,expver=xxxx,stream=oper,date=20261202,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}
   ...  # the eight fields of the 20261202 database

Only the eight fields from 20261202 remain.

Wipe a database containing unexpected files
-------------------------------------------

By default, ``fdb wipe`` deletes only files that it knows belong to the database. If the
database directory contains anything else, the wipe refuses to proceed. Add a file to the
remaining database to see this:

.. code-block:: console

   $ touch root/od:xxxx:oper:20261202:1200:g/unexpected_file

   $ fdb wipe class=od,expver=xxxx,stream=oper,date=20261202,time=1200
   Wiping for request
   ...  # catalogue, index and data files that would be deleted
   Unexpected entries in FDB database:
       .../root/od:xxxx:oper:20261202:1200:g/unexpected_file
   ...
   Rerun command with --doit flag to delete unused files

   $ fdb wipe --doit class=od,expver=xxxx,stream=oper,date=20261202,time=1200
   Wiping for request
   ...
   Unclean FDB database has the following unknown URIs:
   URI[scheme=file,name=.../root/od:xxxx:oper:20261202:1200:g/unexpected_file]
   ...
   Wipe cannot proceed without --unsafe-wipe-all.
   ...  # error: Cannot fully wipe unclean FDB database

``--unsafe-wipe-all`` wipes the database together with any unknown files in
its directory:

.. code-block:: console

   $ fdb wipe --doit --unsafe-wipe-all class=od,expver=xxxx,stream=oper,date=20261202,time=1200
   Wiping for request
   ...
   Unlinking: .../root/od:xxxx:oper:20261202:1200:g/unexpected_file
   ...  # the database's own files

   $ fdb list class=od,expver=xxxx
   Listing for request
   list,
           class=od,
           expver=xxxx

The list is now empty. See :doc:`../cli_tools/purge` and
:doc:`../cli_tools/wipe` for more options.

Overlay
========

``fdb overlay`` makes an existing database visible under a different dataset
key, for example a different ``class`` or ``expver``, without copying its
data. The root is now empty, so first write the step-1 fields again:

.. code-block:: console

   $ fdb write data_step_1.grib
   Processing data_step_1.grib

Overlay the 20261201 database onto ``expver=yyyy``. ``fdb overlay`` takes the
source and the target database keys; give each key in full, including
``domain=g``:

.. code-block:: console

   $ fdb overlay class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g
   Applying {class=od,expver=xxxx,stream=oper,date=20261201,time=1200,domain=g} onto {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}

   $ tree root
   root
   ├── od:xxxx:oper:20261201:1200:g
   │   ├── ...  # index, data, schema and toc files
   ├── od:xxxx:oper:20261202:1200:g
   │   ├── ...
   └── od:yyyy:oper:20261201:1200:g
       ├── schema
       └── toc

   4 directories, 14 files

The new ``yyyy`` database contains no data. Its TOC refers to the TOC of the
``xxxx`` database:

.. code-block:: console

   $ fdb dump-toc root/od:yyyy:oper:20261201:1200:g/toc
   TOC_INIT  ... key: {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}, sub-toc: no
   TOC_SUB_TOC ... path: .../root/od:xxxx:oper:20261201:1200:g/toc

List
----

Listing ``expver=yyyy`` shows the overlaid fields under their new key:

.. code-block:: console

   $ fdb list class=od,expver=yyyy
   Listing for request
   list,
           class=od,
           expver=yyyy

   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=168}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=130}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=131}

With ``--location``, you can see that they are still stored in the ``xxxx``
database's files:

.. code-block:: console

   $ fdb list --location class=od,expver=yyyy
   Listing for request
   list,
           class=od,
           expver=yyyy

   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}, TocFieldLocation[uri=URI[scheme=file,name=.../root/od:xxxx:oper:20261201:1200:g/fc:sfc.<generated>.data],offset=0,length=660,remapKey={}]
   ...  # 3 more fields, also in od:xxxx:oper:20261201:1200:g

Read
----

Read two of the overlaid fields with a request for ``expver=yyyy``:

.. code-block:: console

   $ echo 'retrieve,class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g,type=fc,levtype=pl,levelist=500,step=1,param=130/131' > request-yyyy.mars

   $ fdb read request-yyyy.mars overlay.grib
   retrieve,class=od,type=fc,stream=oper,levtype=pl,date=20261201,time=1200,step=1,expver=yyyy,domain=g,levelist=500,param=130/131
   ...  # read and write rates

   $ grib_ls -m overlay.grib
   overlay.grib
   domain  levtype  levelist  date      time  step  param    class  type  stream  expver
   g       pl       500       20261201  1200  1     130.128  od     fc    oper    yyyy
   g       pl       500       20261201  1200  1     131.128  od     fc    oper    yyyy
   2 of 2 messages in overlay.grib

   2 of 2 total messages in 1 files

The stored messages have ``expver=xxxx``; FDB rewrites the expver of fields
read through the overlay, so the retrieved GRIB matches the request.

Write
-----

Fields written to the source database later on also appear through the
overlay. Write the step-2 fields as usual, with ``expver=xxxx``:

.. code-block:: console

   $ fdb write data_step_2.grib
   Processing data_step_2.grib

   $ fdb list class=od,expver=yyyy
   Listing for request
   list,
           class=od,
           expver=yyyy

   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=2,param=167}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=2,param=168}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=2,levelist=500,param=130}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=2,levelist=500,param=131}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=167}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=sfc}{step=1,param=168}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=130}
   {class=od,expver=yyyy,stream=oper,date=20261201,time=1200,domain=g}{type=fc,levtype=pl}{step=1,levelist=500,param=131}

The step-2 fields for 20261201 now appear under ``expver=yyyy``, alongside
the step-1 fields. Only the 20261201 database is overlaid, so the step-2
fields for 20261202 do not. The new fields were written to the ``xxxx``
database; the ``yyyy`` database still contains no data:

.. code-block:: console

   $ tree root/od:yyyy:oper:20261201:1200:g
   root/od:yyyy:oper:20261201:1200:g
   ├── schema
   └── toc

   1 directory, 2 files

An overlay can be removed with ``fdb overlay --remove``, but it cannot then be
reapplied. See :doc:`../cli_tools/overlay` for details and further examples.
