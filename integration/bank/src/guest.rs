//! Calls into the compiled Atto object.
use crate::Error;

extern "C" {
    // The compiler still exports the entry under its historical name.
    fn oreslang_scalar_entry(a: i64, b: i64, c: i64, d: i64, result: *mut i64) -> i32;
}

/// The change in balance, or zero if the command is refused.
pub fn decide(balance: i64, command: i64, amount: i64) -> Result<i64, Error> {
    call([1, balance, command, amount])
}

pub fn apply_event(balance: i64, change: i64) -> Result<i64, Error> {
    call([2, balance, change, 0])
}

fn call([a, b, c, d]: [i64; 4]) -> Result<i64, Error> {
    let mut result = 0;
    // SAFETY: the guest is a pure function of four integers. It writes one
    // i64 through `result`, which is valid for the whole call.
    match unsafe { oreslang_scalar_entry(a, b, c, d, &mut result) } {
        0 => Ok(result),
        status => Err(Error::Guest(status)),
    }
}
