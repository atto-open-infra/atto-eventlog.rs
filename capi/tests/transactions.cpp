// Moves money between event-sourced actors of atto-source.llvm that keep their state on
// five nodes, for tests/transactions.rs. DIRECTORY holds journal.conf.
//   transactions check DIRECTORY SECOND         all checks. SECOND is the same for another process
//   transactions run DIRECTORY ACCOUNTS FROM    transfers from number FROM on, until it is
//                                               killed. Prints "done N" after each
//   transactions settle DIRECTORY ACCOUNTS N    repeats all up to N, which must be stored,
//                                               and maybe the next one. Then checks every balance
#include "atto_eventlog_storage.hpp"

#include "EventSourcedTransactionV1.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>

using namespace atto::event_sourced_v1;
extern "C" const Program atto_event_sourced_program_v1;
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #x); std::exit(1); } } while (0)

static Bytes open_account(const std::string& owner) { Bytes out; put32(out, 1); put_prefixed(out, owner); return out; }
static Bytes amount(std::uint32_t which, std::int64_t cents) { Bytes out; put32(out, which); put64(out, static_cast<std::uint64_t>(cents)); return out; }
static Bytes deposit(std::int64_t cents) { return amount(2, cents); }
static Bytes withdraw(std::int64_t cents) { return amount(3, cents); }
/// The balance is the first field of the stored state.
static std::int64_t balance(const Actor& actor) {
    const Bytes state = actor.machine().state();
    std::uint64_t out = 0;
    for (std::size_t i = 0; i < 8; ++i) out = out << 8 | state.at(i);
    return static_cast<std::int64_t>(out);
}

/// The last owner can still have a lease.
static std::unique_ptr<Actor> take(Storage& storage, const std::string& key) {
    for (int tries = 0;; ++tries) {
        try {
            return std::make_unique<Actor>(storage, atto_event_sourced_program_v1, key);
        } catch (const Error& error) {
            if (std::string(error.what()) != "HELD" || tries == 300) throw;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

static void check(const std::string& directory, const std::string& second) {
    EventlogStorage storage(directory);
    const auto alice = take(storage, "alice"), bob = take(storage, "bob"), carol = take(storage, "carol");
    Actor &a = *alice, &b = *bob, &c = *carol;
    CHECK(Transaction::commit("open", {{&a, deposit(100)}, {&b, deposit(10)}, {&c, deposit(1)}}).status == Status::Committed);

    auto reply = Transaction::commit("one", {{&a, withdraw(30)}, {&b, deposit(30)}});
    CHECK(reply.status == Status::Committed && reply.replies.size() == 2 && !reply.replies[0].duplicate);
    CHECK(balance(a) == 70 && balance(b) == 40);
    const auto before = a.machine().version();
    // The order of the actors does not matter.
    reply = Transaction::commit("one", {{&b, deposit(30)}, {&a, withdraw(30)}});
    CHECK(reply.status == Status::Committed && reply.replies[0].duplicate && reply.replies[1].duplicate);
    CHECK(reply.replies[1].version == before && balance(a) == 70 && balance(b) == 40);
    std::puts("ok a repeat in another order changes nothing");

    reply = Transaction::commit("no", {{&a, deposit(500)}, {&b, withdraw(500)}, {&c, deposit(1)}});
    CHECK(reply.status == Status::Refused && reply.part == std::size_t{1} && reply.detail == "not enough money");
    CHECK(balance(a) == 70 && balance(b) == 40 && balance(c) == 1);
    CHECK(b.submit("rich", deposit(1000)).status == Status::Committed);
    // It would work now, but the answer was given.
    reply = Transaction::commit("no", {{&a, deposit(500)}, {&b, withdraw(500)}, {&c, deposit(1)}});
    CHECK(reply.status == Status::Refused && reply.part == std::size_t{1} && reply.replies[0].duplicate);
    CHECK(balance(a) == 70 && balance(b) == 1040 && balance(c) == 1);
    std::puts("ok one that says no stops all, for good");

    reply = Transaction::commit("one", {{&a, withdraw(31)}, {&b, deposit(31)}});
    CHECK(reply.status == Status::Conflict && balance(a) == 70);
    reply = Transaction::commit("one", {{&a, withdraw(30)}, {&c, deposit(30)}});
    CHECK(reply.status == Status::Conflict && balance(a) == 70 && balance(c) == 1);
    std::puts("ok the same ID for something else is a conflict");

    std::vector<std::unique_ptr<Actor>> many;
    std::vector<Transaction::Command> open;
    for (int i = 0; i < 10; ++i) {
        many.push_back(take(storage, "many-" + std::to_string(i)));
        open.push_back({many.back().get(), open_account(std::string(500, 'x'))});
    }
    reply = Transaction::commit("many", open);
    CHECK(reply.status == Status::Fault && reply.detail == "TOO_LARGE");
    for (const auto& one : many) CHECK(one->machine().version() == 0);
    open.resize(4);
    CHECK(Transaction::commit("four", open).status == Status::Committed);
    std::puts("ok too much for one command stores nothing");

    // An attempt that is stored can be smaller than its repeat.
    const auto part = [&](const std::string& key, std::size_t size) {
        Part one;
        one.stream = Stream{storage.tenant(), "demo.bank", "BankAccount.account", key}.id();
        one.append.operation = "sizes";
        one.append.request = Bytes(32, 7);
        one.append.reply = Bytes(size, 9);
        return one;
    };
    std::vector<Part> parts = {part("size-1", 5), part("size-2", 5)};
    for (Part& one : parts) one.epoch = storage.take(one.stream).epoch;
    CHECK(!storage.find_operation_all(parts));
    CHECK(!storage.append_all(parts)[0].duplicate);
    for (Part& one : parts) one.append.reply.resize(3000);
    const auto found = storage.append_all(parts);
    CHECK(found.size() == 2 && found[1].duplicate && found[1].reply == Bytes(5, 9));
    for (Part& one : parts) one.append.operation = "new";
    bool failed = false;
    try { storage.append_all(parts); } catch (const Error& error) { failed = std::string(error.what()) == "TOO_LARGE"; }
    CHECK(failed && !storage.find_operation_all(parts));
    std::puts("ok an earlier smaller attempt is found");

    // Another process takes one of two actors after a lease.
    for (int i = 0; i < 3; ++i) storage.renew();
    EventlogStorage other(second);
    const auto taken = take(other, "bob");
    CHECK(balance(*taken) == 1040);
    failed = false;
    parts = {part("size-1", 5), part("size-2", 5)};
    parts[0].epoch = storage.take(parts[0].stream).epoch;
    parts[1].epoch = 99;
    try { storage.find_operation_all(parts); } catch (const PartError& error) { failed = error.part == 1 && std::string(error.what()) == "STALE_EPOCH"; }
    CHECK(failed);
    reply = Transaction::commit("late", {{&a, withdraw(1)}, {&b, deposit(1)}});
    CHECK(reply.status == Status::Stale && reply.part == std::size_t{1});
    CHECK(balance(*taken) == 1040);
    CHECK(a.submit("alone", deposit(1)).status == Status::Committed && balance(a) == 71);
    std::puts("ok an owner that lost one actor changes none, and keeps the other");
}

/// Transfer n of a plan that everyone can repeat. Every seventh asks for too much.
struct Transfer {
    std::size_t from, to;
    std::int64_t cents;
    Transfer(std::int64_t n, std::size_t accounts)
        : from(static_cast<std::size_t>(n) % accounts), to((from + 1 + static_cast<std::size_t>(n / 3) % (accounts - 1)) % accounts), cents(n % 7 == 0 ? 1000000 : 1 + n % 5) {}
};
static constexpr std::int64_t START = 1000;

static int work(const std::string& directory, std::size_t count, std::int64_t from, bool settle) {
    EventlogStorage storage(directory);
    std::vector<std::unique_ptr<Actor>> accounts;
    std::vector<Transaction::Command> first;
    for (std::size_t i = 0; i < count; ++i) {
        accounts.push_back(take(storage, "account-" + std::to_string(i)));
        first.push_back({accounts.back().get(), deposit(START)});
        storage.renew();
    }
    std::vector<std::int64_t> expected(count, START);
    if (Transaction::commit("start", first).status != Status::Committed) return 3;
    for (std::int64_t n = settle ? 1 : from;; ++n) {
        if (settle && n > from + 1) break;
        const Transfer one(n, count);
        storage.renew();
        const auto reply = Transaction::commit("transfer-" + std::to_string(n), {{accounts[one.from].get(), withdraw(one.cents)}, {accounts[one.to].get(), deposit(one.cents)}});
        // The owner does not know what happened. The next one finds out.
        if (reply.status != Status::Committed && reply.status != Status::Refused) return 3;
        // The plan is made so that only these are refused.
        CHECK((reply.status == Status::Refused) == (one.cents > START));
        if (settle) {
            if (n <= from) CHECK(reply.replies[0].duplicate && reply.replies[1].duplicate);
            if (reply.status == Status::Committed) {
                expected[one.from] -= one.cents;
                expected[one.to] += one.cents;
            }
        } else {
            std::printf("done %lld\n", static_cast<long long>(n));
            std::fflush(stdout);
        }
    }
    for (std::size_t i = 0; i < count; ++i) CHECK(balance(*accounts[i]) == expected[i]);
    return 0;
}

int main(int count, char** args) {
    const std::string mode = count > 1 ? args[1] : "";
    try {
        if (mode == "check" && count == 4) return check(args[2], args[3]), 0;
        if ((mode == "run" || mode == "settle") && count == 5) return work(args[2], std::stoul(args[3]), std::stoll(args[4]), mode == "settle");
    } catch (const Error& error) {
        std::fprintf(stderr, "%s\n", error.what());
        return 3;
    }
    return 64;
}
