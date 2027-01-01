#pragma once
// Keeps the event-sourced actors of atto-source.llvm in a journal on several computers.
// Use it in place of Store. The program needs libatto_eventlog_c, and the host calls
// renew() of the service several times in each lease.
#include "atto_eventlog.h"

#include "EventSourcedActorV1.hpp"

namespace atto::event_sourced_v1 {
class EventlogStorage : public Storage {
public:
    /// The directory holds journal.conf and the certificates.
    explicit EventlogStorage(const std::string& directory) {
        char error[512] = "";
        log_ = atto_eventlog_open(directory.c_str(), error, sizeof error);
        if (!log_) fail(std::string("JOURNAL_CONFIGURATION: ") + error);
        tenant_ = atto_eventlog_tenant(log_);
    }
    ~EventlogStorage() override { atto_eventlog_close(log_); }

    const std::string& tenant() const override { return tenant_; }

    Taken take(const Bytes& stream) override {
        Taken out;
        check(atto_eventlog_take(log_, view(stream), &out.epoch, &out.head));
        Snapshot found{};
        atto_eventlog_bytes state;
        const int code = atto_eventlog_snapshot(log_, view(stream), &found.version, &found.schema, &state);
        if (code != ATTO_EVENTLOG_OK) {
            release(stream, out.epoch);
            check(code);
        }
        found.state = bytes(state);
        if (found.version > 0) out.snapshot = std::move(found);
        return out;
    }

    Page read(const Bytes& stream, std::int64_t, std::int64_t after) override {
        const atto_eventlog_event* events = nullptr;
        std::size_t count = 0;
        check(atto_eventlog_read(log_, view(stream), after, &events, &count));
        Page page;
        // A page can be short, so only an empty one is the end. The effects are read
        // next, and that finds out if this is still the owner.
        page.more = count > 0;
        for (std::size_t i = 0; i < count; ++i) page.events.push_back({events[i].kind, events[i].schema, bytes(events[i].payload)});
        return page;
    }

    std::optional<Receipt> find_operation(const Bytes& stream, std::int64_t epoch, const std::string& operation, const Bytes& request) override {
        std::int32_t found = 0;
        atto_eventlog_receipt receipt;
        check(atto_eventlog_resolve(log_, view(stream), epoch, view(operation), view(request), &found, &receipt));
        if (!found) return std::nullopt;
        return Receipt{receipt.head, bytes(receipt.reply), true};
    }

    Receipt append(const Bytes& stream, std::int64_t epoch, const Append& a) override {
        std::vector<atto_eventlog_event> events;
        for (const Event& event : a.events) events.push_back({event.kind, event.schema, view(event.payload)});
        std::vector<atto_eventlog_bytes> outbox;
        for (const Bytes& item : a.outbox) outbox.push_back(view(item));
        atto_eventlog_receipt receipt;
        const int code = atto_eventlog_append(log_, view(stream), epoch, a.expected, view(a.operation), view(a.request),
                                              events.data(), events.size(), view(a.reply), outbox.data(), outbox.size(), &receipt);
        if (code == ATTO_EVENTLOG_TOO_LARGE) {
            // An earlier attempt was decided from another state, and could be smaller.
            if (auto old = find_operation(stream, epoch, a.operation, a.request)) return std::move(*old);
        }
        check(code);
        Receipt out{receipt.head, bytes(receipt.reply), receipt.replayed != 0};
        // The state is a second command. A start only takes longer without it.
        if (a.snapshot && !out.duplicate) (void)atto_eventlog_save(log_, view(stream), epoch, out.version, SNAPSHOT_SCHEMA, view(*a.snapshot));
        return out;
    }

    void save_snapshot(const Bytes& stream, std::int64_t epoch, std::int64_t version, const Bytes& state) override {
        check(atto_eventlog_save(log_, view(stream), epoch, version, SNAPSHOT_SCHEMA, view(state)));
    }

    /// An entry is the number of effects up to this one.
    std::vector<Effect> pending(const Bytes& stream, std::int64_t epoch, std::int64_t after) override {
        const atto_eventlog_effect* effects = nullptr;
        std::size_t count = 0;
        check(atto_eventlog_pending(log_, view(stream), epoch, static_cast<std::uint32_t>(after), &effects, &count));
        std::vector<Effect> out;
        for (std::size_t i = 0; i < count; ++i) {
            const Bytes operation = bytes(effects[i].operation);
            out.push_back(stored_effect(stream, after + static_cast<std::int64_t>(i) + 1, std::string(operation.begin(), operation.end()),
                                        effects[i].position, bytes(effects[i].payload)));
        }
        return out;
    }

    void confirm(const Bytes& stream, std::int64_t epoch, const std::string& operation, std::int64_t position) override {
        check(atto_eventlog_confirm(log_, view(stream), epoch, view(operation), position));
    }

    void renew() override { check(atto_eventlog_renew(log_)); }
    void release(const Bytes& stream, std::int64_t epoch) override { check(atto_eventlog_release(log_, view(stream), epoch)); }

private:
    template <class Text> static atto_eventlog_bytes view(const Text& text) {
        return {reinterpret_cast<const std::uint8_t*>(text.data()), text.size()};
    }
    static Bytes bytes(atto_eventlog_bytes from) { return from.size ? Bytes(from.data, from.data + from.size) : Bytes(); }

    static void check(int code) {
        switch (code) {
            case ATTO_EVENTLOG_OK: return;
            case ATTO_EVENTLOG_STALE: fail("STALE_EPOCH");
            case ATTO_EVENTLOG_CONFLICT: fail("OPERATION_CONFLICT");
            case ATTO_EVENTLOG_MOVED: fail("VERSION_CONFLICT");
            case ATTO_EVENTLOG_TOO_LARGE: fail("TOO_LARGE");
            case ATTO_EVENTLOG_CORRUPT: fail("CORRUPT_JOURNAL");
            case ATTO_EVENTLOG_HELD: fail("HELD");
            case ATTO_EVENTLOG_UNKNOWN: fail("COMMIT_FAILED");
            case ATTO_EVENTLOG_UNAVAILABLE: fail("JOURNAL_UNAVAILABLE");
            case ATTO_EVENTLOG_FORBIDDEN: fail("JOURNAL_FORBIDDEN");
            case ATTO_EVENTLOG_OUTDATED: fail("JOURNAL_OUTDATED");
            case ATTO_EVENTLOG_NOT_FOUND: fail("UNKNOWN_EFFECT");
            case ATTO_EVENTLOG_RESERVED: fail("STREAM_RESERVED");
            case ATTO_EVENTLOG_NOT_PREPARED: fail("NOT_PREPARED");
            default: fail("JOURNAL_FAILED");
        }
    }

    atto_eventlog* log_ = nullptr;
    std::string tenant_;
};
}  // namespace atto::event_sourced_v1
