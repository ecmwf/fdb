// SPDX-FileCopyrightText: 1996- European Centre for Medium-Range Weather Forecasts (ECMWF)
// SPDX-License-Identifier: Apache-2.0


#include "fdb5/database/Archiver.h"

#include "fdb5/LibFdb5.h"
#include "fdb5/api/helpers/Callback.h"
#include "fdb5/database/ArchiveVisitor.h"
#include "fdb5/database/BaseArchiveVisitor.h"
#include "fdb5/database/Store.h"
#include "fdb5/rules/Rule.h"
#include "fdb5/rules/Schema.h"

#include "eckit/config/Resource.h"
#include "eckit/log/Log.h"

#include <ctime>
#include <exception>
#include <mutex>

namespace fdb5 {

//----------------------------------------------------------------------------------------------------------------------

bool Database::connectionLost() const {
    return (catalogue_ && catalogue_->connectionLost()) || (store_ && store_->connectionLost());
}

Archiver::Archiver(const Config& dbConfig, const ArchiveCallback& callback) :
    dbConfig_(dbConfig), db_(nullptr), callback_(callback) {}

Archiver::~Archiver() {
    std::lock_guard<std::recursive_mutex> lock(flushMutex_);
    for (auto& [key, db] : databases_) {
        try {
            flushDatabase(db);
        }
        catch (const std::exception& e) {
            eckit::Log::error() << "Archiver flush failed during destruction for " << key << ": " << e.what()
                                << std::endl;
        }
        catch (...) {
            eckit::Log::error() << "Archiver flush failed during destruction for " << key
                                << " with an unknown exception" << std::endl;
        }
    }
}

void Archiver::archive(const Key& key, const void* data, size_t len) {
    // Take the lock as visitor takes a reference to prev_ during construction
    std::lock_guard lock(flushMutex_);
    auto visitor = ArchiveVisitor::create(*this, key, data, len, callback_);
    archive(key, *visitor);
}

void Archiver::archive(const Key& key, BaseArchiveVisitor& visitor) {

    std::lock_guard<std::recursive_mutex> lock(flushMutex_);
    visitor.rule(nullptr);

    dbConfig_.schema().expand(key, visitor);

    const Rule* rule = visitor.rule();
    if (rule == nullptr) {  // Make sure we did find a rule that matched
        std::ostringstream oss;
        oss << "FDB: Could not find a rule to archive " << key;
        throw eckit::SeriousBug(oss.str());
    }
    // validate metadata
    rule->check(key);
}

void Archiver::flushDatabase(Database& db) {
    // flush the store, pass the number of flushed fields to the catalogue
    const auto archived = db.store_->flush();
    db.catalogue_->flush(archived);
}

void Archiver::flush() {
    std::lock_guard<std::recursive_mutex> lock(flushMutex_);
    for (auto i = databases_.begin(); i != databases_.end(); ++i) {
        try {
            flushDatabase(i->second);
        }
        catch (...) {
            // A database that lost its connection to a server cannot be flushed again: drop it, so that the next
            // archive() opens it again
            if (i->second.connectionLost()) {
                databases_.erase(i);
            }
            throw;
        }
    }
}

void Archiver::dropLostDatabase(std::map<Key, Database>::iterator i) {
    eckit::Log::warning() << "Connection lost for database " << i->first << ", closing it" << std::endl;
    // Removed before it is flushed: if fields archived since the last flush may not have been stored, the flush throws,
    // and only this once
    Database lost = std::move(i->second);
    databases_.erase(i);
    flushDatabase(lost);
}

void Archiver::selectDatabase(const Key& dbKey) {

    auto i = databases_.find(dbKey);

    if (i != databases_.end() && i->second.connectionLost()) {
        // e.g. after a server restart: open it again
        dropLostDatabase(i);
        i = databases_.end();
    }

    if (i != databases_.end()) {
        db_ = &(i->second);
        i->second.time_ = ::time(0);
        return;
    }

    static size_t fdbMaxNbDBsOpen = eckit::Resource<size_t>("fdbMaxNbDBsOpen", 64);

    {
        std::lock_guard<std::mutex> cacheLock(cacheMutex_);
        if (databases_.size() >= fdbMaxNbDBsOpen) {
            bool found = false;
            time_t oldest = ::time(0) + 24 * 60 * 60;
            Key oldK;
            for (auto i = databases_.begin(); i != databases_.end(); ++i) {
                if (i->second.time_ <= oldest) {
                    found = true;
                    oldK = i->first;
                    oldest = i->second.time_;
                }
            }
            if (found && databases_[oldK].connectionLost()) {
                dropLostDatabase(databases_.find(oldK));
            }
            else if (found) {
                // flushing before evicting from cache
                std::lock_guard<std::recursive_mutex> lock(flushMutex_);

                flushDatabase(databases_[oldK]);

                eckit::Log::info() << "Closing database " << *databases_[oldK].catalogue_ << std::endl;
                databases_.erase(oldK);
            }
        }

        std::shared_ptr<CatalogueWriter> cat = CatalogueWriterFactory::instance().build(dbKey, dbConfig_);
        ASSERT(cat);

        // If this database is locked for writing then this is an error
        if (!cat->enabled(ControlIdentifier::Archive)) {
            std::ostringstream ss;
            ss << "Database " << *cat << " matched for archived is LOCKED against archiving";
            throw eckit::UserError(ss.str(), Here());
        }

        db_ = &(databases_[dbKey] = Database{::time(0), cat, cat->buildStore()});
    }
}

void Archiver::print(std::ostream& out) const {
    out << "Archiver["
        << "]" << std::endl;
}

//----------------------------------------------------------------------------------------------------------------------

}  // namespace fdb5
