/* The journal that runs on several computers, for programs that are not written in
 * Rust. Link with libatto_eventlog_c. The rules are in docs/CONTRACT.md and
 * net/README.md.
 *
 * Every call blocks until a majority of the nodes answers or the time in
 * journal.conf has passed. A handle has one user at a time. What a call returns stays
 * valid until the next call with the same handle. */
#ifndef ATTO_EVENTLOG_H
#define ATTO_EVENTLOG_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct atto_eventlog atto_eventlog;

/* `data` can be NULL if `size` is 0. */
typedef struct {
    const uint8_t *data;
    size_t size;
} atto_eventlog_bytes;

typedef struct {
    uint32_t kind, schema;
    atto_eventlog_bytes payload;
} atto_eventlog_event;

/* Something to send that no receiver has confirmed. */
typedef struct {
    atto_eventlog_bytes operation;
    int64_t position;
    atto_eventlog_bytes payload;
} atto_eventlog_effect;

typedef struct {
    /* The stream's head after the operation. */
    int64_t head;
    atto_eventlog_bytes reply;
    /* 1 if the operation was stored by an earlier call, and 0 if by this one. */
    int32_t replayed;
} atto_eventlog_receipt;

/* What a command does to one stream. The fields mean the same as in `append`. */
typedef struct {
    atto_eventlog_bytes stream;
    int64_t epoch, expected;
    const atto_eventlog_event *events;
    size_t event_count;
    atto_eventlog_bytes reply;
    const atto_eventlog_bytes *outbox;
    size_t outbox_count;
} atto_eventlog_part;

/* A transaction over streams in different journals. Its name is the same in all. */
typedef struct {
    atto_eventlog_bytes operation;
    /* From atto_eventlog_digest. */
    uint8_t request[32];
} atto_eventlog_transaction;

enum {
    ATTO_EVENTLOG_UNDECIDED = 0,
    ATTO_EVENTLOG_COMMITTED = 1,
    ATTO_EVENTLOG_CANCELLED = 2
};

enum {
    ATTO_EVENTLOG_OK = 0,
    /* The stream has a newer owner. */
    ATTO_EVENTLOG_STALE = 1,
    /* The operation ID was used for another request. */
    ATTO_EVENTLOG_CONFLICT = 2,
    /* The stream is not at the expected head. */
    ATTO_EVENTLOG_MOVED = 3,
    /* One command is at most 4,096 bytes, with everything in it. Nothing was sent. */
    ATTO_EVENTLOG_TOO_LARGE = 4,
    ATTO_EVENTLOG_CORRUPT = 5,
    /* The stream has an owner that is there. Nothing changed. Try again later. */
    ATTO_EVENTLOG_HELD = 6,
    /* It is stored, or still can be. Repeat the same call to find out. */
    ATTO_EVENTLOG_UNKNOWN = 7,
    /* It is not stored and will not be. Too few nodes answer. */
    ATTO_EVENTLOG_UNAVAILABLE = 8,
    /* The certificate does not allow this stream. */
    ATTO_EVENTLOG_FORBIDDEN = 9,
    /* A node is too old for this command, or does not say that it knows it. */
    ATTO_EVENTLOG_OUTDATED = 10,
    /* There is no such effect. */
    ATTO_EVENTLOG_NOT_FOUND = 11,
    /* An argument has the wrong form. */
    ATTO_EVENTLOG_INVALID = 12,
    ATTO_EVENTLOG_FAILED = 13,
    /* The stream waits for a decision. See atto_eventlog_in_doubt. */
    ATTO_EVENTLOG_RESERVED = 14,
    /* This stream never promised a change for that transaction. */
    ATTO_EVENTLOG_NOT_PREPARED = 15
};

/* Reads DIRECTORY/journal.conf, ca.der, cert.der and key.der. It connects to no node
 * yet. Returns NULL if that fails, and writes the reason to `error`, cut to `size`. */
atto_eventlog *atto_eventlog_open(const char *directory, char *error, size_t size);
/* Does not release the streams. NULL is allowed. */
void atto_eventlog_close(atto_eventlog *log);
/* The tenant in journal.conf. It is valid until the handle is closed. */
const char *atto_eventlog_tenant(const atto_eventlog *log);

/* `stream` is the encoded ID. See src/stream.rs. */

/* Become the owner. Earlier owners cannot write after this. */
int32_t atto_eventlog_take(atto_eventlog *log, atto_eventlog_bytes stream, int64_t *epoch, int64_t *head);
/* The last saved state. `sequence` is 0 if there is none. */
int32_t atto_eventlog_snapshot(atto_eventlog *log, atto_eventlog_bytes stream, int64_t *sequence,
                               uint32_t *schema, atto_eventlog_bytes *state);
/* The events after `after`. Ask again until there are none. */
int32_t atto_eventlog_read(atto_eventlog *log, atto_eventlog_bytes stream, int64_t after,
                           const atto_eventlog_event **events, size_t *count);
/* Store one command's events, reply and outbox, or nothing. */
int32_t atto_eventlog_append(atto_eventlog *log, atto_eventlog_bytes stream, int64_t epoch, int64_t expected,
                             atto_eventlog_bytes operation, atto_eventlog_bytes request,
                             const atto_eventlog_event *events, size_t event_count, atto_eventlog_bytes reply,
                             const atto_eventlog_bytes *outbox, size_t outbox_count,
                             atto_eventlog_receipt *receipt);
/* The receipt of an earlier operation. `found` is 0 if there is none. */
int32_t atto_eventlog_resolve(atto_eventlog *log, atto_eventlog_bytes stream, int64_t epoch,
                              atto_eventlog_bytes operation, atto_eventlog_bytes request, int32_t *found,
                              atto_eventlog_receipt *receipt);
/* Save the state at the head, so that the next owner reads fewer events. */
int32_t atto_eventlog_save(atto_eventlog *log, atto_eventlog_bytes stream, int64_t epoch, int64_t sequence,
                           uint32_t schema, atto_eventlog_bytes state);
/* Effects that are not confirmed, without the first `skip`. Ask again until there
 * are none, and confirm none in between. */
int32_t atto_eventlog_pending(atto_eventlog *log, atto_eventlog_bytes stream, int64_t epoch, uint32_t skip,
                              const atto_eventlog_effect **effects, size_t *count);
int32_t atto_eventlog_confirm(atto_eventlog *log, atto_eventlog_bytes stream, int64_t epoch,
                              atto_eventlog_bytes operation, int64_t position);

/* Keep every stream that this handle took. Call it several times in each lease (5
 * seconds by default), also while nothing else happens. Most calls do nothing. */
int32_t atto_eventlog_renew(atto_eventlog *log);
/* Let the next owner take the stream at once. */
int32_t atto_eventlog_release(atto_eventlog *log, atto_eventlog_bytes stream, int64_t epoch);

/* Change several streams of this journal with one command, or none of them. This handle
 * must own them all. `receipts` has room for one receipt for each part. If one part is
 * the reason for an error, `*refused` is its place, and otherwise `count`. All parts
 * together must fit in one command. */
int32_t atto_eventlog_append_all(atto_eventlog *log, atto_eventlog_bytes operation, atto_eventlog_bytes request,
                                 const atto_eventlog_part *parts, size_t count, atto_eventlog_receipt *receipts,
                                 size_t *refused);
/* The receipts of an earlier atto_eventlog_append_all. Of each part, only `stream` and
 * `epoch` count. */
int32_t atto_eventlog_resolve_all(atto_eventlog *log, atto_eventlog_bytes operation, atto_eventlog_bytes request,
                                  const atto_eventlog_part *parts, size_t count, int32_t *found,
                                  atto_eventlog_receipt *receipts);

/* Streams in different journals change together like this. See "Streams in different
 * files or groups" in docs/CONTRACT.md.
 *
 * 1. Choose one stream as the home. Prepare the change of every other one.
 * 2. If all of them are prepared, append the home's own change, with the same operation
 *    and request. That commits the transaction. Otherwise cancel it in the home.
 * 3. Commit or cancel it in the others, as the home has decided.
 *
 * After ATTO_EVENTLOG_UNKNOWN from the home, only the home knows. Repeat the call or ask
 * atto_eventlog_decision, and never cancel it in the others before that. */

/* The digest of a request, for atto_eventlog_transaction. */
void atto_eventlog_digest(atto_eventlog_bytes request, uint8_t digest[32]);
/* Promise a change. Nobody sees it yet, and the stream takes no other command until the
 * decision. `home` must be enough for the next owner to find the home. `*decision` is
 * ATTO_EVENTLOG_UNDECIDED, or this stream has already followed the decision, and only
 * then there is a receipt. */
int32_t atto_eventlog_prepare(atto_eventlog *log, atto_eventlog_bytes operation, atto_eventlog_bytes request,
                              const atto_eventlog_part *part, atto_eventlog_bytes home, int32_t *decision,
                              atto_eventlog_receipt *receipt);
/* Make a promised change visible, after the home has committed. */
int32_t atto_eventlog_commit_prepared(atto_eventlog *log, atto_eventlog_bytes stream, int64_t epoch,
                                      const atto_eventlog_transaction *transaction, atto_eventlog_receipt *receipt);
/* In the home, decide that the transaction is cancelled. In the others, follow that.
 * ATTO_EVENTLOG_CONFLICT means that it is committed. */
int32_t atto_eventlog_cancel(atto_eventlog *log, atto_eventlog_bytes stream, int64_t epoch,
                             const atto_eventlog_transaction *transaction, atto_eventlog_bytes reply,
                             atto_eventlog_receipt *receipt);
/* The transaction that a stream waits for. Ask after every take, before the first
 * append. `found` is 0 if there is none. */
int32_t atto_eventlog_in_doubt(atto_eventlog *log, atto_eventlog_bytes stream, int32_t *found,
                               atto_eventlog_transaction *transaction, atto_eventlog_bytes *home);
/* The streams of the tenant that wait for a decision, in the order of their bytes, after one
 * of them or from the start if `after` is empty. At most `limit`, and at most 256. It does
 * not wait long for an answer. Nodes from before this call never give one, and then it is
 * ATTO_EVENTLOG_UNAVAILABLE. */
int32_t atto_eventlog_waiting(atto_eventlog *log, atto_eventlog_bytes after, uint32_t limit,
                              const atto_eventlog_bytes **streams, size_t *count);
/* What the home has decided. Anyone of the tenant can ask. ATTO_EVENTLOG_UNDECIDED is
 * no answer yet, because it can change, or come from a node that is behind. To get an
 * answer, take the home and cancel. */
int32_t atto_eventlog_decision(atto_eventlog *log, atto_eventlog_bytes home,
                               const atto_eventlog_transaction *transaction, int32_t *decision,
                               atto_eventlog_receipt *receipt);

#ifdef __cplusplus
}
#endif
#endif
