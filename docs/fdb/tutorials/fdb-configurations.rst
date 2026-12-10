FDB Configurations
##################

:doc:`simple-fdb` used one local FDB with a single root. This follow-on
tutorial will build on that example to explore routing, storage layout, and
remote access. These are configuration examples; step-by-step commands and
output will be added as each example is developed. Create the empty, writable
root directories referenced in each example before use; do not point them at
the Simple FDB archive.

SelectFDB
=========

A ``type: select`` configuration routes fields to different FDBs according
to their metadata. We will use two local backends: one with
``select: class=rd``, the other with ``excludes: [class=rd]``. The first
accepts ``rd`` fields; the second accepts fields whose class is not ``rd``.
For example, ``select.yaml`` uses separate physical roots so a request
visiting both lanes does not scan the same catalogue twice:

.. code-block:: yaml

   type: select
   schema: ./schema
   fdbs:
     - select: class=rd
       type: local
       engine: toc
       spaces:
         - handler: Default
           roots:
             - path: ./root-rd
     - excludes: [class=rd]
       type: local
       engine: toc
       spaces:
         - handler: Default
           roots:
             - path: ./root-other

The parent schema is inherited by both local lanes. These two rules are
disjoint; if rules overlap, their order matters because a field is archived
into the first matching lane.

Here **underspecified** means the request omits ``class``; **specified**
means ``class=rd`` or ``class=od``. Assume the other keys needed for the
operation are present. The table shows *lane matching*, not whether a lane
contains fields or whether the tool accepts the request:

.. list-table::
   :header-rows: 1
   :widths: 16 28 28 28

   * - Tool
     - ``class`` omitted
     - ``class=rd``
     - ``class=od``
   * - ``fdb-write``
     - Not a valid field for this schema (``class`` is required).
     - First lane (``select``).
     - Second lane (``excludes``).
   * - ``fdb-list``
     - **Both** lanes.
     - First lane only.
     - Second lane only.
   * - ``fdb-read``
     - Second lane only; the ``select`` lane requires ``class`` in the request.
     - First lane only.
     - Second lane only.
   * - ``fdb-wipe``
     - **Both** lanes.
     - First lane only.
     - Second lane only.

``fdb-write`` sends each field to the **first** matching lane; the query tools
visit **all** matching lanes. For list/wipe, a missing ``select`` key is
provisionally matched, while an ``excludes`` condition rejects a lane only
when it explicitly matches (a missing excluded key does not exclude it).
Read instead requires ``class`` to visit the ``select`` lane; an
underspecified read is **not** a way to retrieve from both lanes. It can
still visit the excludes-only lane, but returns no fields with this schema
because ``class`` is required by the dataset key.

By default ``fdb-list`` requires ``class,expver`` and ``fdb-wipe`` requires
``class,expver,stream,date,time``. To *try* the missing-class case you must
explicitly relax ``--minimum-keys`` (and still supply enough other keys).
Never do this with ``fdb-wipe --doit`` outside a disposable archive: a broad
request could wipe both lanes. ``--all`` for list/wipe bypasses lane selection
altogether.

For multi-value requests, ``select`` accepts a lane if *any* value for each
key matches; ``excludes`` rejects it only if *all* values for each key match.
Selecting a lane does not guarantee the backend contains matching fields.
See :doc:`../content/config-schema` for the configuration format.

Separate Catalogues and Stores
==============================

The **catalogue** holds indexes and metadata; the **store** holds GRIB field
bytes. We will replace the single ``roots`` entry with ``catalogueRoots``
and ``storeRoots`` and inspect where the resulting files are written. For
example, ``separate.yaml`` keeps both local but puts their files in different
places:

.. code-block:: yaml

   type: local
   engine: toc
   schema: ./schema
   spaces:
     - handler: Default
       catalogueRoots:
         - path: ./catalogue-root
       storeRoots:
         - path: ./store-root

The catalogue root holds the TOC, schema and indexes; the store root holds
the GRIB data files.

RemoteFDB
=========

A ``type: remote`` client talks to FDB servers instead of accessing the
local archive directly. We will set up local catalogue and store servers,
then use the client to list and read fields over the connection. For a
single-machine example, use three files (choose unused ports):

``catalogue.yaml``:

.. code-block:: yaml

   type: catalogue
   serverPort: 8002
   supportedConnections: [1]
   engine: toc
   schema: ./schema
   stores:
     - default: "localhost:8003"
   spaces:
     - handler: Default
       roots:
         - path: ./remote-catalogue-root

``store.yaml``:

.. code-block:: yaml

   type: store
   serverPort: 8003
   supportedConnections: [1]
   store: file
   spaces:
     - handler: Default
       roots:
         - path: ./remote-store-root

``client.yaml``:

.. code-block:: yaml

   type: remote
   host: localhost
   port: 8002
   engine: remote
   store: remote

The client connects to the catalogue on port 8002; that server directs data
access to the store on port 8003. These configurations assume both servers
run from the directory containing ``schema`` and the roots, and are not for
use on an untrusted network. See :doc:`../content/remote` for the remote
architecture and configuration.
