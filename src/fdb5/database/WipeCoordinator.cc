// SPDX-FileCopyrightText: 2025- European Centre for Medium-Range Weather Forecasts (ECMWF)
// SPDX-License-Identifier: Apache-2.0

#include "fdb5/database/WipeCoordinator.h"
#include "eckit/log/Log.h"
#include "fdb5/LibFdb5.h"
#include "fdb5/api/helpers/WipeIterator.h"

namespace fdb5 {

// ---------------------------------------------------------------------------------------------------

namespace {

// RAII helper to restore control state on exit in case wipe fails.
struct RestoreControlStateOnExit {
    CatalogueWipeState& state;

    ~RestoreControlStateOnExit() {
        try {
            state.restoreControlState();
        }
        catch (...) {
            eckit::Log::warning() << "Failed to restore control state after wipe (db " << state.dbKey() << ")"
                                  << std::endl;
        }
    }
};

}  // namespace


WipeElements WipeCoordinator::wipe(CatalogueWipeState& catalogueWipeState, bool doit, bool unsafeWipeAll) const {

    RestoreControlStateOnExit restoreControlState{catalogueWipeState};

    auto& storeWipeStates = catalogueWipeState.storeStates();

    size_t totalURIsToDelete = catalogueWipeState.countURIsToDelete();
    if (totalURIsToDelete == 0) {
        LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - no URIs to delete" << std::endl;
        return generateWipeElements(catalogueWipeState, storeWipeStates, {}, unsafeWipeAll);
    }

    LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - processing store wipe states" << std::endl;

    const Config& config = catalogueWipeState.config();

    // Contact each of the relevant stores.
    for (const auto& [storeURI, storeState] : storeWipeStates) {
        storeState->store(config).finaliseWipeState(*storeState, doit, unsafeWipeAll);
    }

    UnknownsBuckets unknownURIs = gatherUnknowns(catalogueWipeState, storeWipeStates);

    bool unclean = !unknownURIs.catalogue.empty() || std::any_of(unknownURIs.store.begin(), unknownURIs.store.end(),
                                                                 [](const auto& pair) { return !pair.second.empty(); });

    if (doit && unclean && !unsafeWipeAll) {
        eckit::Log::warning() << "Unclean FDB database has the following unknown URIs:" << std::endl;
        for (const auto& uri : unknownURIs.catalogue) {
            eckit::Log::warning() << uri << std::endl;
        }
        for (const auto& [storeURI, uris] : unknownURIs.store) {
            for (auto& uri : uris) {
                eckit::Log::warning() << uri << std::endl;
            }
        }
        eckit::Log::warning() << "Wipe cannot proceed without --unsafe-wipe-all." << std::endl;

        throw eckit::Exception("Cannot fully wipe unclean FDB database");
    }

    if (doit && (!unclean || unsafeWipeAll)) {
        doWipeURIs(catalogueWipeState, storeWipeStates, unknownURIs, unsafeWipeAll);
    }

    LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - completed" << std::endl;

    return generateWipeElements(catalogueWipeState, storeWipeStates, unknownURIs, unsafeWipeAll);
}

WipeCoordinator::UnknownsBuckets WipeCoordinator::gatherUnknowns(
    const CatalogueWipeState& catalogueWipeState,
    const std::map<eckit::URI, std::unique_ptr<StoreWipeState>>& storeWipeStates) const {
    UnknownsBuckets unknowns;
    const Config& config = catalogueWipeState.config();

    // 1) The catalogue should ignore URIs belonging to stores.
    for (const auto& uri : catalogueWipeState.unrecognisedURIs()) {
        bool found = false;
        for (const auto& [storeURI, storeState] : storeWipeStates) {
            if (storeState->store(config).uriBelongs(uri)) {
                found = true;
                break;
            }
        }
        if (!found) {
            unknowns.catalogue.insert(uri);
        }
    }

    // 2) Each store should ignore URIs belonging to the catalogue.
    for (const auto& [storeURI, storeState] : storeWipeStates) {
        for (const auto& uri : storeState->unrecognisedURIs()) {
            if (catalogueWipeState.catalogue().uriBelongs(uri)) {
                continue;
            }
            unknowns.store[storeURI].insert(uri);
        }
    }

    return unknowns;
}

/// @todo: reduce URI copying here. We do not need the WipeState after this function call, so could move URIs out of it.
/// @todo: wiping on object storage will result in many data URIs being deleted and/or marked as safe, as every field is
///   kept in a separate object. This method could potentially generate a summary to keep the wipe report more concise.
WipeElements WipeCoordinator::generateWipeElements(
    CatalogueWipeState& catalogueWipeState,
    const std::map<eckit::URI, std::unique_ptr<StoreWipeState>>& storeWipeStates, const UnknownsBuckets& unknownURIs,
    bool unsafeWipeAll) const {

    WipeElements report{};

    for (const auto& el : catalogueWipeState.extractWipeElements()) {
        report.push_back(el);
    }

    for (const auto& [storeURI, storeState] : storeWipeStates) {
        for (const auto& el : storeState->extractWipeElements()) {
            report.push_back(el);
        }
    }

    // Report unknowns
    std::set<eckit::URI> unknownURIsSet;
    for (const auto& uri : unknownURIs.catalogue) {
        unknownURIsSet.insert(uri);
    }
    for (const auto& [storeURI, uris] : unknownURIs.store) {
        for (const auto& uri : uris) {
            unknownURIsSet.insert(uri);
        }
    }

    if (!unknownURIsSet.empty()) {
        report.push_back(
            WipeElement(WipeElementType::UNKNOWN, "Unexpected entries in FDB database:", std::move(unknownURIsSet)));

        if (!unsafeWipeAll) {
            report.push_back(WipeElement(WipeElementType::ERROR, "Cannot fully wipe unclean FDB database:"));
        }
    }

    return report;
}

void WipeCoordinator::doWipeURIs(const CatalogueWipeState& catalogueWipeState,
                                 const std::map<eckit::URI, std::unique_ptr<StoreWipeState>>& storeWipeStates,
                                 const UnknownsBuckets& unknownBuckets, bool unsafeWipeAll) const {

    LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - DOIT! performing wipe operations" << std::endl;

    const Config& config = catalogueWipeState.config();
    std::unique_ptr<Catalogue> catalogue = CatalogueReaderFactory::instance().build(catalogueWipeState.dbKey(), config);

    // 1. Mask indexes
    /// @todo: This requires better test coverage...
    LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - masking index entries" << std::endl;
    catalogue->maskIndexEntries(catalogueWipeState.indexesToMask());

    // 2. Wipe all database in a single operation if supported and appropriate
    /// @note: at this point we are already certain we can proceed with unsafe operations
    /// @note: this line creates a map which will tell which stores were not possible to wipe in one go
    std::map<eckit::URI, bool> storeWiped;

    for (const auto& [uri, storeState] : storeWipeStates) {
        storeWiped[uri] = false;
    }

    bool catWipeAll = catalogueWipeState.safeURIs().empty();
    if (catWipeAll) {
        LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - attempting store wipe all" << std::endl;
        bool fullWipeSupported = true;
        for (const auto& [uri, storeState] : storeWipeStates) {
            const Store& store = storeState->store(config);
            if (store.doUnsafeFullWipe()) {
                storeWiped[uri] = true;
            }
            else {
                fullWipeSupported = false;
            }
        }
        if (fullWipeSupported) {
            LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - attempting catalogue wipe all" << std::endl;
            if (catalogue->doUnsafeFullWipe()) {
                return;
            }
            /// @note: if stores support full wipe but catalogue does not, we proceed to
            /// wipe as usual, having the stores already wiped
        }
    }

    // 3. Wipe unknown files if unsafeWipeAll
    if (unsafeWipeAll) {
        LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - wiping unknown URIs" << std::endl;
        catalogue->doWipeUnknowns(unknownBuckets.catalogue);

        for (const auto& [uri, storeState] : storeWipeStates) {
            if (storeWiped[uri]) {
                continue;
            }

            auto it = unknownBuckets.store.find(uri);
            if (it != unknownBuckets.store.end()) {
                storeState->store(config).doWipeUnknowns(it->second);
            }
        }
    }

    // 4. Wipe files known by the stores
    LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - wiping store known URIs" << std::endl;
    for (const auto& [uri, storeState] : storeWipeStates) {
        if (storeWiped[uri]) {
            continue;
        }
        const Store& store = storeState->store(config);
        store.doWipeURIs(*storeState);
    }

    // 5. Wipe files known by the catalogue
    LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - wiping catalogue known URIs" << std::endl;
    catalogue->doWipeURIs(catalogueWipeState);

    // 6. wipe empty databases
    LOG_DEBUG_LIB(LibFdb5) << "WipeCoordinator::wipe - wiping empty databases" << std::endl;
    catalogue->doWipeEmptyDatabase();

    // If we wiped the entire catalogue, we should not reset its control state.
    if (catWipeAll) {
        catalogueWipeState.clearControlState();
    }

    const auto catalogueURI = catalogue->uri();
    for (const auto& [uri, storeState] : storeWipeStates) {
        if (storeWiped[uri]) {
            continue;
        }
        // A TOC file store may have no remaining data while the catalogue still needs
        // the shared directory (e.g. a target retaining its overlay links).
        if (!catWipeAll && catalogueURI.scheme() == "toc" && uri.scheme() == "file" &&
            catalogueURI.path().sameAs(uri.path())) {
            continue;
        }
        const Store& store = storeState->store(config);
        store.doWipeEmptyDatabase();
    }
}

}  // namespace fdb5
