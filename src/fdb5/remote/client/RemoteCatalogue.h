
#pragma once

#include "fdb5/api/helpers/ControlIterator.h"
#include "fdb5/config/Config.h"
#include "fdb5/database/Catalogue.h"
#include "fdb5/database/DbStats.h"
#include "fdb5/database/Index.h"
#include "fdb5/database/Key.h"
#include "fdb5/database/Store.h"
#include "fdb5/remote/client/Client.h"

#include "eckit/filesystem/URI.h"

#include <cstddef>
#include <exception>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

namespace fdb5::remote {

// class RemoteCatalogueArchiver;
//----------------------------------------------------------------------------------------------------------------------

class RemoteCatalogue : public CatalogueReader, public CatalogueWriter, public CatalogueImpl, public Client {

public:  // types

    static const char* typeName() { return "remote"; }

public:  // methods

    RemoteCatalogue(const Key& key, const Config& config);
    RemoteCatalogue(const eckit::URI& uri, const Config& config);

    ~RemoteCatalogue() override;

    // From CatalogueWriter
    const Index& currentIndex() override;
    bool createIndex(const Key& idxKey, size_t datumKeySize) override;
    void archive(const Key& idxKey, const Key& datumKey, std::shared_ptr<const FieldLocation> fieldLocation) override;
    void overlayDB(const Catalogue& otherCatalogue, const std::set<std::string>& variableKeys, bool unmount) override;
    void index(const Key& key, const eckit::URI& uri, eckit::Offset offset, eckit::Length length) override;
    void reconsolidate() override;

    // From CatalogueReader
    DbStats stats() const override { return {}; }
    bool retrieve(const Key& /*key*/, Field& /*field*/) const override { return false; }

    // From Catalogue
    bool selectIndex(const Key& idxKey) override;
    const Key currentIndexKey() override;
    void deselectIndex() override;
    const Schema& schema() const override;
    const Rule& rule() const override;

    bool uriBelongs(const eckit::URI& uri) const override;

    void dump(std::ostream& out, bool simple = false,
              const eckit::Configuration& conf = eckit::LocalConfiguration()) const override;
    StatsReportVisitor* statsReportVisitor() const override;
    PurgeVisitor* purgeVisitor(const Store& store) const override;
    MoveVisitor* moveVisitor(const Store& store, const metkit::mars::MarsRequest& request, const eckit::URI& dest,
                             eckit::Queue<MoveElement>& queue) const override;
    void control(const ControlAction& action, const ControlIdentifiers& identifiers) const override;
    std::vector<fdb5::Index> indexes(bool sorted = false) const override;
    void maskIndexEntries(const std::set<Index>& indexes) const override;

    void allMasked(std::set<std::pair<eckit::URI, eckit::Offset>>& metadata, std::set<eckit::URI>& data) const override;
    void print(std::ostream& out) const override;

    std::string type() const override { return typeName(); }

    bool open() override;
    void flush(size_t archivedFields) override;
    void clean() override;
    void close() override;
    bool connectionLost() const override { return !connectionUsable(); }
    bool exists() const override;
    void checkUID() const override;
    eckit::URI uri() const override;

    CatalogueWipeState wipeInit() const override;
    bool markIndexForWipe(const Index&, bool, CatalogueWipeState&) const override { NOTIMP; }
    void finaliseWipeState(CatalogueWipeState& wipeState) const override { NOTIMP; }

    bool doWipeURIs(const CatalogueWipeState& wipeState) const override;
    bool doWipeUnknowns(const std::set<eckit::URI>& unknownURIs) const override;
    void doWipeEmptyDatabase() const override;
    bool doUnsafeFullWipe() const override;

protected:

    void loadSchema() override;

private:

    // From Client
    const eckit::Configuration& clientConfig() const override;
    // handlers for incoming messages - to be defined in the client class
    bool handle(Message message, uint32_t requestID) override;
    bool handle(Message message, uint32_t requestID, eckit::Buffer&& payload) override;

    // From CatalogueReader
    // not implemented since the catalogue traversal is performed on the remote side
    std::optional<Axis> computeAxis(const std::string& keyword) const override { NOTIMP; }

protected:

    ControlIdentifiers controlIdentifiers_;

private:

    Key currentIndexKey_;
    mutable std::optional<std::reference_wrapper<const RuleDatabase>> rule_;
    mutable std::unique_ptr<Schema> schema_;

    // Throws the first failure of the archive cycle, if any
    void rethrowFailure() const;

    // Records the failure of the archive cycle, unless one is already recorded (the first is the most specific)
    void recordFailure(const std::exception_ptr& failure);

    std::mutex archiveMutex_;
    size_t numLocations_{0};

    // The first failure of the archive cycle. An archive request is not a blocking request: if the server fails to
    // archive a field location, its error is not the answer to any pending request. It is retained here, so that
    // flush() reports it, rather than the loss of the connection that the server aborts right after. A failed flush
    // is recorded too: the locations of the cycle are lost, so a retry (e.g. by the destructor of the archiver) must
    // report the same failure, rather than a count mismatch.
    mutable std::mutex failureMutex_;
    std::exception_ptr failure_;
};

//----------------------------------------------------------------------------------------------------------------------

}  // namespace fdb5::remote
