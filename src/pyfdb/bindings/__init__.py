import findlibs

# findlibs resolves libfdb5 from FDB5_DIR / FDB5_HOME / an installed fdb5lib
# package. Without any configuration it raises ModuleNotFoundError naming the
# lookup; keep it out of the guard below so a missing configuration is not
# misreported as a broken compiled extension.
findlibs.load("fdb5")

try:
    from ._pyfdb_bindings import (
        AccessIdentifier,
        AccessTime,
        Config,
        ControlAction,
        ControlElement,
        ControlIdentifier,
        DataHandle,
        FDB,
        FDBToolRequest,
        IndexAxis,
        ListElement,
        PurgeElement,
        StatsElement,
        URI,
        WipeElement,
        WipeElementType,
        __fdb5_build_version__,
        init_bindings,
        version_info,
    )
except ImportError as exc:
    raise ImportError(
        "pyfdb's compiled pybind11 extension (_pyfdb_bindings) failed to import. "
        "This usually means it wasn't built, or was built for a "
        "different Python version/platform."
    ) from exc

# Initialize eckit::Main once on package import — the single place this happens.
init_bindings()

__all__ = [
    "AccessIdentifier",
    "AccessTime",
    "Config",
    "ControlAction",
    "ControlElement",
    "ControlIdentifier",
    "DataHandle",
    "FDB",
    "FDBToolRequest",
    "IndexAxis",
    "ListElement",
    "PurgeElement",
    "StatsElement",
    "URI",
    "WipeElement",
    "WipeElementType",
    "__fdb5_build_version__",
    "init_bindings",
    "version_info",
]
