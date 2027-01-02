// Runs the accounts of bank.atto on five nodes. DIRECTORY has journal.conf and a certificate.
//   bank DIRECTORY open NAME
//   bank DIRECTORY deposit ID NAME CENTS
//   bank DIRECTORY transfer ID FROM TO CENTS
//   bank DIRECTORY show NAME...
// ID names the payment. Repeat a command with the same ID if you do not know what happened:
// it is carried out once.
//
// A real server would keep its accounts open, and renew them while it runs. This program
// does one thing and then lets go of them.
#include "atto_eventlog_storage.hpp"

#include "EventSourcedTransactionV1.hpp"

#include <chrono>
#include <iostream>
#include <memory>
#include <thread>

using namespace atto::event_sourced_v1;
extern "C" const Program atto_event_sourced_program_v1;

// A command starts with the number of its case. Text has its length first.
static Bytes opening(const std::string& owner) { Bytes out; put32(out, 1); put_prefixed(out, owner); return out; }
static Bytes money(std::uint32_t which, std::int64_t cents) { Bytes out; put32(out, which); put64(out, static_cast<std::uint64_t>(cents)); return out; }
static Bytes deposit(std::int64_t cents) { return money(2, cents); }
static Bytes withdraw(std::int64_t cents) { return money(3, cents); }

/// The fields of a stored record are in the order of their names, so the balance is first.
static std::int64_t balance(const Actor& account) {
    std::uint64_t out = 0;
    for (std::size_t i = 0; i < 8; ++i) out = out << 8 | account.machine().state().at(i);
    return static_cast<std::int64_t>(out);
}

/// Becomes the owner. If the last one was killed, this waits until its lease is over.
static std::unique_ptr<Actor> take(Storage& storage, const std::string& name) {
    for (int tries = 0;; ++tries) {
        try {
            return std::make_unique<Actor>(storage, atto_event_sourced_program_v1, name);
        } catch (const Error& error) {
            if (std::string(error.what()) != "HELD" || tries == 600) throw;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

static int say(Status status, bool duplicate, const std::string& detail) {
    switch (status) {
        case Status::Committed: std::cout << (duplicate ? "done before\n" : "done\n"); return 0;
        case Status::Refused: std::cout << "refused: " << detail << "\n"; return 1;
        case Status::Conflict: std::cout << "this ID belongs to another payment\n"; return 1;
        default: std::cout << "try again with the same ID: " << detail << "\n"; return 2;
    }
}

int main(int count, char** args) try {
    const std::vector<std::string> words(args + 1, args + count);
    const std::string what = words.size() > 2 ? words[1] : "";
    std::vector<std::unique_ptr<Actor>> accounts;
    int code = 64;
    if (what == "show") {
        EventlogStorage storage(words[0]);
        for (std::size_t i = 2; i < words.size(); ++i) {
            accounts.push_back(take(storage, words[i]));
            std::cout << words[i] << " " << balance(*accounts.back()) << "\n";
            accounts.back()->release();
        }
        return 0;
    }
    EventlogStorage storage(words.empty() ? "" : words[0]);
    if (what == "open" && words.size() == 3) {
        accounts.push_back(take(storage, words[2]));
        const Reply reply = accounts[0]->submit("open", opening(words[2]));
        code = say(reply.status, reply.duplicate, reply.detail);
    } else if (what == "deposit" && words.size() == 5) {
        accounts.push_back(take(storage, words[3]));
        const Reply reply = accounts[0]->submit(words[2], deposit(std::stoll(words[4])));
        code = say(reply.status, reply.duplicate, reply.detail);
    } else if (what == "transfer" && words.size() == 6) {
        const std::int64_t cents = std::stoll(words[5]);
        for (const auto& name : {words[3], words[4]}) accounts.push_back(take(storage, name));
        // Both accounts change, or none.
        const auto reply = Transaction::commit(words[2], {{accounts[0].get(), withdraw(cents)}, {accounts[1].get(), deposit(cents)}});
        code = say(reply.status, !reply.replies.empty() && reply.replies[0].duplicate, reply.detail);
    } else {
        std::cerr << "usage: see bank.cpp\n";
    }
    for (const auto& account : accounts) account->release();
    return code;
} catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 2;
}
