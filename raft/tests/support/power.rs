//! Power loss for SQLite files. Every time SQLite syncs a file, this keeps a
//! copy of what the disk then holds. `lose` puts those copies back, so that
//! everything written since the last sync is gone.
use rusqlite::ffi;
use std::collections::BTreeMap;
use std::ffi::{c_char, c_int, CStr};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, Once, OnceLock};

type Methods = ffi::sqlite3_io_methods;

struct Disk {
    original: ffi::sqlite3_vfs,
    /// By the address of SQLite's file object.
    files: BTreeMap<usize, (PathBuf, usize)>,
    synced: BTreeMap<PathBuf, Vec<u8>>,
}

// SAFETY: the pointers in it are functions and static data of SQLite.
unsafe impl Send for Disk {}

static DISK: OnceLock<Mutex<Disk>> = OnceLock::new();

fn disk() -> std::sync::MutexGuard<'static, Disk> {
    DISK.get().expect("installed").lock().unwrap()
}

/// Watch every file that SQLite opens in this process from now on.
pub fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // SAFETY: SQLite's default file system stays valid for the process,
        // and the changed copy is never freed.
        unsafe {
            assert_eq!(ffi::sqlite3_initialize(), ffi::SQLITE_OK);
            let original = *ffi::sqlite3_vfs_find(std::ptr::null());
            let disk = Disk {
                original,
                files: BTreeMap::new(),
                synced: BTreeMap::new(),
            };
            assert!(DISK.set(Mutex::new(disk)).is_ok());
            let watched = Box::leak(Box::new(original));
            watched.pNext = std::ptr::null_mut();
            watched.zName = c"watched".as_ptr();
            watched.xOpen = Some(open);
            watched.xDelete = Some(delete);
            assert_eq!(ffi::sqlite3_vfs_register(watched, 1), ffi::SQLITE_OK);
        }
    });
}

unsafe extern "C" fn open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    let original = disk().original.xOpen.unwrap();
    let status = original(vfs, name, file, flags, out);
    if status == ffi::SQLITE_OK && !name.is_null() && !(*file).pMethods.is_null() {
        let path = PathBuf::from(CStr::from_ptr(name).to_str().unwrap());
        let methods = (*file).pMethods;
        // One small copy per open file, which a test process can afford.
        let watched: &'static mut Methods = Box::leak(Box::new(*methods));
        watched.xSync = Some(sync);
        (*file).pMethods = watched;
        let mut disk = disk();
        disk.files.insert(file as usize, (path, methods as usize));
    }
    status
}

unsafe extern "C" fn delete(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    sync_names: c_int,
) -> c_int {
    let original = disk().original.xDelete.unwrap();
    let path = PathBuf::from(CStr::from_ptr(name).to_str().unwrap());
    disk().synced.remove(&path);
    original(vfs, name, sync_names)
}

unsafe extern "C" fn sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    let (path, methods) = disk().files[&(file as usize)].clone();
    let methods = &*(methods as *const Methods);
    let status = methods.xSync.unwrap()(file, flags);
    if status == ffi::SQLITE_OK {
        let mut size = 0;
        assert_eq!(methods.xFileSize.unwrap()(file, &mut size), ffi::SQLITE_OK);
        let mut bytes = vec![0u8; size as usize];
        if size > 0 {
            let read = methods.xRead.unwrap();
            let to = bytes.as_mut_ptr().cast();
            assert_eq!(read(file, to, size as c_int, 0), ffi::SQLITE_OK);
        }
        disk().synced.insert(path, bytes);
    }
    status
}

/// What the disk holds for each SQLite file under `dir`. Take this before the
/// files are closed, because closing them writes and syncs.
pub fn held(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    // SQLite resolves symbolic links before it opens a file.
    let dir = dir.canonicalize().unwrap();
    let synced = disk().synced.clone();
    let mine = synced
        .into_iter()
        .filter(|(path, _)| path.parent() == Some(&dir));
    mine.collect()
}

/// Leave only what `held` returned.
pub fn lose(dir: &Path, held: &BTreeMap<PathBuf, Vec<u8>>) {
    let dir = dir.canonicalize().unwrap();
    for entry in std::fs::read_dir(&dir).unwrap() {
        std::fs::remove_file(entry.unwrap().path()).unwrap();
    }
    let mut disk = disk();
    disk.synced.retain(|path, _| path.parent() != Some(&dir));
    for (path, bytes) in held {
        std::fs::write(path, bytes).unwrap();
        disk.synced.insert(path.clone(), bytes.clone());
    }
}

/// The files in `from` were moved to `to`. What was synced goes with them, and
/// what the disk held in `to` under the same names is gone.
pub fn moved(from: &Path, to: &Path) {
    // One of the two directories may not exist any more, but its parent does.
    let real = |dir: &Path| {
        let parent = dir.parent().unwrap().canonicalize().unwrap();
        parent.join(dir.file_name().unwrap())
    };
    let (from, to) = (real(from), real(to));
    let mut disk = disk();
    let all = std::mem::take(&mut disk.synced);
    let (mine, mut rest): (BTreeMap<_, _>, BTreeMap<_, _>) = all
        .into_iter()
        .partition(|(path, _)| path.parent() == Some(&from));
    rest.extend(
        mine.into_iter()
            .map(|(path, bytes)| (to.join(path.file_name().unwrap()), bytes)),
    );
    disk.synced = rest;
}
