// For tests/event_sourced_service_v1_host.cpp of atto-source.llvm.
#pragma once
#include "atto_eventlog_storage.hpp"

/// The tenant is in journal.conf.
struct TestStorage : atto::event_sourced_v1::EventlogStorage {
    TestStorage(const std::string& directory, const std::string&) : EventlogStorage(directory) {}
};
