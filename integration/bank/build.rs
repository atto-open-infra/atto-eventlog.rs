//! Compile the Atto guest to a native object and link it into this crate.
use std::{env, fs, path::PathBuf, process::Command};

const GUEST: &str = "guests/bank_account.atto";

fn main() {
    println!("cargo:rerun-if-changed={GUEST}");
    println!("cargo:rerun-if-env-changed=ATTOC_CRANELIFT");
    let compiler = env::var("ATTOC_CRANELIFT")
        .expect("set ATTOC_CRANELIFT to a built attoc-cranelift; see integration/bank/README.md");
    println!("cargo:rerun-if-changed={compiler}");
    // The compiler refuses paths that go through symbolic links.
    let guest = fs::canonicalize(GUEST).unwrap();
    let built = Command::new(&compiler)
        .arg("emit-object")
        .arg(guest)
        .output()
        .unwrap_or_else(|e| panic!("cannot run {compiler}: {e}"));
    assert!(
        built.status.success(),
        "guest did not compile: {}",
        String::from_utf8_lossy(&built.stderr)
    );
    let object = PathBuf::from(env::var("OUT_DIR").unwrap()).join("bank_account.o");
    fs::write(&object, built.stdout).unwrap();
    println!("cargo:rustc-link-arg={}", object.display());
}
