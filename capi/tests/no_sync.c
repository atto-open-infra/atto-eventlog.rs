/* For ATTO_NODE_PRELOAD, see machines.rs: a system that says that data is on disk
 * before it is. */
#include <sys/types.h>

int fsync(int file) { (void)file; return 0; }
int fdatasync(int file) { (void)file; return 0; }
int sync_file_range(int file, off_t from, off_t size, unsigned flags) {
    (void)file, (void)from, (void)size, (void)flags;
    return 0;
}
