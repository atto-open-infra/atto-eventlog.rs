/* Moves money between accounts in two journals, and then between two in the first one.
 * transfer HERE THERE FROM TO THIRD: two directories with journal.conf, and three
 * streams as hexadecimal numbers. FROM and THIRD are in HERE, and TO is in THERE. */
#include "../include/atto_eventlog.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    uint8_t id[600];
    atto_eventlog_bytes stream;
    int64_t epoch, head;
} account;

static atto_eventlog_bytes text(const char *from) {
    atto_eventlog_bytes bytes = {(const uint8_t *)from, strlen(from)};
    return bytes;
}

static void expect(int good, const char *what, int line) {
    if (good) return;
    fprintf(stderr, "transfer.c:%d: %s\n", line, what);
    exit(1);
}
#define EXPECT(what) expect((what), #what, __LINE__)
#define OK(call) EXPECT((call) == ATTO_EVENTLOG_OK)

static void take(account *out, atto_eventlog *log, const char *hex) {
    unsigned byte = 0;
    memset(out, 0, sizeof *out);
    while (sscanf(hex + 2 * out->stream.size, "%2x", &byte) == 1) out->id[out->stream.size++] = (uint8_t)byte;
    out->stream.data = out->id;
    OK(atto_eventlog_take(log, out->stream, &out->epoch, &out->head));
}

static atto_eventlog_part change(const account *one, const atto_eventlog_event *event) {
    atto_eventlog_part part;
    memset(&part, 0, sizeof part);
    part.stream = one->stream;
    part.epoch = one->epoch;
    part.expected = one->head;
    part.events = event;
    part.event_count = 1;
    part.reply = text("ok");
    return part;
}

int main(int count, char **args) {
    char error[200] = "";
    EXPECT(count == 6);
    atto_eventlog *here = atto_eventlog_open(args[1], error, sizeof error);
    atto_eventlog *there = atto_eventlog_open(args[2], error, sizeof error);
    EXPECT(here && there);
    account from, to, third;
    take(&from, here, args[3]);
    take(&to, there, args[4]);
    take(&third, here, args[5]);
    const atto_eventlog_event less = {1, 1, text("-5")}, more = {2, 1, text("+5")};
    const atto_eventlog_bytes request = text("move 5"), operation = text("between");
    const atto_eventlog_part paying = change(&from, &less), receiving = change(&to, &more);
    atto_eventlog_transaction id = {operation, {0}}, waits;
    atto_eventlog_receipt receipt, both[2];
    atto_eventlog_bytes home;
    int32_t decision = -1, found = -1;
    size_t refused = 0;

    atto_eventlog_digest(request, id.request);
    OK(atto_eventlog_prepare(there, operation, request, &receiving, from.stream, &decision, &receipt));
    EXPECT(decision == ATTO_EVENTLOG_UNDECIDED);
    OK(atto_eventlog_append(here, from.stream, from.epoch, from.head, operation, request, paying.events, 1,
                            paying.reply, NULL, 0, &receipt));
    from.head = receipt.head;

    /* What the next owner of the receiver does, if this one is gone by now. */
    OK(atto_eventlog_in_doubt(there, to.stream, &found, &waits, &home));
    EXPECT(found == 1 && home.size == from.stream.size && !memcmp(home.data, from.id, home.size));
    EXPECT(waits.operation.size == operation.size && !memcmp(waits.request, id.request, 32));
    OK(atto_eventlog_decision(here, from.stream, &id, &decision, &receipt));
    EXPECT(decision == ATTO_EVENTLOG_COMMITTED && receipt.head == from.head);
    OK(atto_eventlog_commit_prepared(there, to.stream, to.epoch, &id, &receipt));
    EXPECT(receipt.head == to.head + 1 && receipt.reply.size == 2);
    EXPECT(atto_eventlog_cancel(there, to.stream, to.epoch, &id, text("no"), &receipt) == ATTO_EVENTLOG_CONFLICT);

    /* One command is enough inside one journal. */
    const atto_eventlog_part parts[2] = {change(&from, &less), change(&third, &more)};
    OK(atto_eventlog_append_all(here, text("inside"), request, parts, 2, both, &refused));
    EXPECT(refused == 2 && both[0].head == from.head + 1 && both[1].head == third.head + 1);
    OK(atto_eventlog_resolve_all(here, text("inside"), request, parts, 2, &found, both));
    EXPECT(found == 1 && both[1].replayed == 1 && both[1].reply.size == 2);

    atto_eventlog_close(there);
    atto_eventlog_close(here);
    puts("moved");
    return 0;
}
