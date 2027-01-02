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

    /// One command in the log of the nodes. All parts together must fit in it.
    std::vector<Receipt> append_all(const std::vector<Part>& parts) override {
        if (parts.empty()) fail("INVALID_PARTS");
        struct Lists {
            std::vector<atto_eventlog_event> events;
            std::vector<atto_eventlog_bytes> outbox;
        };
        std::vector<Lists> lists(parts.size());
        std::vector<atto_eventlog_part> changes = owners(parts);
        for (std::size_t i = 0; i < parts.size(); ++i) {
            const Append& a = parts[i].append;
            for (const Event& event : a.events) lists[i].events.push_back({event.kind, event.schema, view(event.payload)});
            for (const Bytes& item : a.outbox) lists[i].outbox.push_back(view(item));
            changes[i].expected = a.expected;
            changes[i].events = lists[i].events.data();
            changes[i].event_count = lists[i].events.size();
            changes[i].reply = view(a.reply);
            changes[i].outbox = lists[i].outbox.data();
            changes[i].outbox_count = lists[i].outbox.size();
        }
        const Append& first = parts[0].append;
        std::vector<atto_eventlog_receipt> receipts(parts.size());
        std::size_t refused = parts.size();
        const int code = atto_eventlog_append_all(log_, view(first.operation), view(first.request), changes.data(), changes.size(),
                                                  receipts.data(), &refused);
        if (code == ATTO_EVENTLOG_TOO_LARGE) {
            // As in append().
            if (auto old = find_operation_all(parts)) return std::move(*old);
        }
        check(code, refused, parts.size());
        std::vector<Receipt> out = all(receipts);
        for (std::size_t i = 0; i < parts.size(); ++i) {
            const Part& part = parts[i];
            if (part.append.snapshot && !out[i].duplicate)
                (void)atto_eventlog_save(log_, view(part.stream), part.epoch, out[i].version, SNAPSHOT_SCHEMA, view(*part.append.snapshot));
        }
        return out;
    }

    std::optional<std::vector<Receipt>> find_operation_all(const std::vector<Part>& parts) override {
        if (parts.empty()) fail("INVALID_PARTS");
        const Append& first = parts[0].append;
        const std::vector<atto_eventlog_part> asked = owners(parts);
        std::vector<atto_eventlog_receipt> receipts(parts.size());
        std::int32_t found = 0;
        const int code = atto_eventlog_resolve_all(log_, view(first.operation), view(first.request), asked.data(), asked.size(), &found, receipts.data());
        if (code == ATTO_EVENTLOG_STALE || code == ATTO_EVENTLOG_CONFLICT) {
            // It does not say which one.
            for (std::size_t i = 0; i < parts.size(); ++i) {
                atto_eventlog_receipt one;
                const int own = atto_eventlog_resolve(log_, view(parts[i].stream), parts[i].epoch, view(first.operation), view(first.request), &found, &one);
                if (own == code) check(code, i, parts.size());
            }
        }
        check(code);
        if (!found) return std::nullopt;
        return all(receipts);
    }

    Settled prepare(const Part& part, const Bytes& home) override {
        const Append& a = part.append;
        std::vector<atto_eventlog_event> events;
        for (const Event& event : a.events) events.push_back({event.kind, event.schema, view(event.payload)});
        std::vector<atto_eventlog_bytes> outbox;
        for (const Bytes& item : a.outbox) outbox.push_back(view(item));
        const atto_eventlog_part change{view(part.stream), part.epoch, a.expected, events.data(), events.size(), view(a.reply), outbox.data(), outbox.size()};
        std::int32_t decision = 0;
        atto_eventlog_receipt receipt;
        check(atto_eventlog_prepare(log_, view(a.operation), view(a.request), &change, view(home), &decision, &receipt));
        return settled(decision, receipt);
    }
    Receipt commit_prepared(const Bytes& stream, std::int64_t epoch, const TransactionName& name) override {
        const atto_eventlog_transaction transaction = named(name);
        atto_eventlog_receipt receipt;
        check(atto_eventlog_commit_prepared(log_, view(stream), epoch, &transaction, &receipt));
        return {receipt.head, bytes(receipt.reply), receipt.replayed != 0};
    }
    Receipt cancel(const Bytes& stream, std::int64_t epoch, const TransactionName& name, const Bytes& reply) override {
        const atto_eventlog_transaction transaction = named(name);
        atto_eventlog_receipt receipt;
        check(atto_eventlog_cancel(log_, view(stream), epoch, &transaction, view(reply), &receipt));
        return {receipt.head, bytes(receipt.reply), receipt.replayed != 0};
    }
    std::optional<InDoubt> in_doubt(const Bytes& stream) override {
        std::int32_t found = 0;
        atto_eventlog_transaction transaction;
        atto_eventlog_bytes home;
        check(atto_eventlog_in_doubt(log_, view(stream), &found, &transaction, &home));
        if (!found) return std::nullopt;
        const Bytes operation = bytes(transaction.operation);
        InDoubt out{{std::string(operation.begin(), operation.end()), {}}, bytes(home)};
        std::copy(std::begin(transaction.request), std::end(transaction.request), out.name.request.begin());
        return out;
    }
    std::vector<Bytes> waiting(const Bytes& after, std::size_t most) override {
        const atto_eventlog_bytes* streams = nullptr;
        std::size_t count = 0;
        check(atto_eventlog_waiting(log_, view(after), static_cast<std::uint32_t>(most), &streams, &count));
        std::vector<Bytes> out;
        for (std::size_t i = 0; i < count; ++i) out.push_back(bytes(streams[i]));
        return out;
    }
    Settled decision(const Bytes& home, const TransactionName& name) override {
        const atto_eventlog_transaction transaction = named(name);
        std::int32_t decision = 0;
        atto_eventlog_receipt receipt;
        check(atto_eventlog_decision(log_, view(home), &transaction, &decision, &receipt));
        return settled(decision, receipt);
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

    /// It points into the name.
    static atto_eventlog_transaction named(const TransactionName& name) {
        atto_eventlog_transaction out;
        out.operation = view(name.operation);
        std::copy(name.request.begin(), name.request.end(), out.request);
        return out;
    }
    static Settled settled(std::int32_t decision, const atto_eventlog_receipt& receipt) {
        if (decision == ATTO_EVENTLOG_UNDECIDED) return {};
        return {decision == ATTO_EVENTLOG_COMMITTED ? Decision::Committed : Decision::Cancelled,
                Receipt{receipt.head, bytes(receipt.reply), receipt.replayed != 0}};
    }

    static std::vector<atto_eventlog_part> owners(const std::vector<Part>& parts) {
        std::vector<atto_eventlog_part> out(parts.size());
        for (std::size_t i = 0; i < parts.size(); ++i) {
            out[i].stream = view(parts[i].stream);
            out[i].epoch = parts[i].epoch;
        }
        return out;
    }
    static std::vector<Receipt> all(const std::vector<atto_eventlog_receipt>& receipts) {
        std::vector<Receipt> out;
        for (const atto_eventlog_receipt& one : receipts) out.push_back({one.head, bytes(one.reply), one.replayed != 0});
        return out;
    }

    /// The error names the part that is the reason, if it is one of them.
    static void check(int code, std::size_t part, std::size_t count) {
        if (part >= count) return check(code);
        try {
            check(code);
        } catch (const Error& error) { throw PartError(part, error.what()); }
    }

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
