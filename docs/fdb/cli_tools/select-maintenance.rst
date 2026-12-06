Maintaining SelectFDB lanes
===========================

SelectFDB routes by metadata, not by physical location. For example, with
separate ``class=rd`` and ``class=od`` lanes, an ``rd`` field moved to a root
only the ``od`` lane can see does not become operational. The old ``rd`` route
cannot find it, and the ``od`` route is not selected for an ``rd`` request.

SelectFDB archives into the **first** matching lane. Listings can combine
results from several lanes (in particular when the request omits a selection
key). Retrieval uses inspection of matching lanes, with a stricter policy
when a selection key is missing. During a migration, verify both the
fully specified ``fdb-read`` request and ``fdb-list --location`` using the
client config. A positive listing alone does not establish that the normal
retrieval or archival route is correct.

How the tools interact
----------------------

:doc:`move`
   There is no ``SelectFDB::move`` implementation. ``fdb-move`` can find the
   source via SelectFDB statistics but then fails at the move call. For a
   **same-key storage migration**, run it under a local TOC config that can
   see the source and authorises the destination for that key. Make the
   destination visible to the matching lane at cutover. If only a subset of
   cycles moves, don't replace the lane's only root and lose the unmoved
   cycles; either expose both roots where appropriate or change the selection
   rules to reflect the split. Avoid presenting two active copies of one key
   through different lanes during cutover.

:doc:`hide`
   This command constructs a TOC catalogue directly. It does not go through
   SelectFDB's lane matcher; a config with only ``type: select`` and nested
   roots is not a suitable maintenance config. Use the owning lane's local
   TOC config and check the physical path in the preview before ``--doit``.

:doc:`overlay`
   This command also constructs TOC catalogues directly. For a cross-lane
   alias, use **one local maintenance config** with a file space for the
   source key pointing at the source root, and a file space for the target
   key pointing at the target lane's root. The client then selects that lane
   using the target key; reading the target TOC follows its absolute link to
   the source. This only works if the process reading the target catalogue
   can access the source at that path. SelectFDB does not follow a second
   lane route to resolve the link, and moving the source does not update it.

``fdb-copy``
   For **rebadging into another lane with independent storage**, retrieve
   from one config and rearchive through the target SelectFDB config. Pass
   explicit message modifiers for the keys that select the new lane. For
   example, if ``rd.mars`` includes ``class=rd,expver=abcd`` and the client
   config has ``rd`` and ``od`` lanes:

   .. code-block:: bash

      fdb-copy --source=hot.yaml --target=select.yaml --raw \
          --modifiers=class=od,expver=0002 rd.mars

   Here the writer sees ``od/0002`` and routes the changed GRIB to the
   operational lane. The original source is not deleted. Verify the destination
   before a separate retirement decision. When copying from an overlay and
   relying on its remapped headers, use a retrieval request file rather than
   ``--from-list``; see :doc:`overlay`.

Runnable example
----------------

:download:`maintenance-demo.sh <maintenance-demo.sh>` builds two SelectFDB
lanes with local TOC roots. With the FDB and ecCodes command-line tools on
``PATH``, run from the bundle root:

.. code-block:: bash

   export PATH="$PWD/build/bin:$PATH"
   bash fdb5/docs/fdb/cli_tools/maintenance-demo.sh select eccodes/samples/regular_ll_sfc_grib1.tmpl

The example shows the unsupported move against the router, a local move whose
data the old route misses, an operational overlay that reads from the research
root, and a real copy routed to the operational lane. It also checks two
failure boundaries: hiding the overlay target does not hide the source, and
moving the source breaks another live overlay but leaves the independent
copy readable. The script prints the sandbox path and leaves its configs and
results for inspection.
