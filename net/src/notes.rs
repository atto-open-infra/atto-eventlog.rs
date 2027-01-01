//! Says why connections fail, without letting anyone flood the log.
use std::collections::BTreeMap;
use std::error::Error;
use std::io::{self, Write};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// How long the same line stays out of the log.
const AGAIN: Duration = Duration::from_secs(60);
/// Different lines per `AGAIN`. Strangers can cause them too.
const MAX_LINES: usize = 64;

/// The lines printed lately: when, and how often they came up since.
#[derive(Default)]
pub(crate) struct Notes(Mutex<BTreeMap<String, (Instant, u64)>>);

impl Notes {
    pub(crate) fn say(&self, line: String) {
        if let Some(line) = self.fresh(Instant::now(), line) {
            // A connection matters more than its line in the log.
            let _ = writeln!(io::stderr(), "{line}");
        }
    }

    fn fresh(&self, now: Instant, line: String) -> Option<String> {
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((at, more)) = seen.get_mut(&line) {
            if now.duration_since(*at) < AGAIN {
                *more += 1;
                return None;
            }
            *at = now;
            return Some(match std::mem::take(more) {
                0 => line,
                more => format!("{line} (and {more} more times before)"),
            });
        }
        if seen.len() >= MAX_LINES {
            seen.retain(|_, (at, _)| now.duration_since(*at) < AGAIN);
        }
        if seen.len() >= MAX_LINES {
            return None;
        }
        seen.insert(line.clone(), (now, 0));
        Some(line)
    }
}

/// Why this side refused a connection. `None` if the other side just left.
pub(crate) fn refusal(why: &(dyn Error + Send + Sync + 'static)) -> Option<String> {
    match why.downcast_ref::<io::Error>().map(io::Error::kind) {
        Some(io::ErrorKind::PermissionDenied) => Some("its certificate is not listed here".into()),
        Some(
            io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe,
        ) => None,
        _ => Some(why.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_line_comes_once_a_minute_and_strangers_cannot_flood() {
        let (notes, start) = (Notes::default(), Instant::now());
        let say = |after, line: &str| notes.fresh(start + Duration::from_secs(after), line.into());
        assert_eq!(say(0, "a").as_deref(), Some("a"));
        assert_eq!(say(1, "a"), None);
        assert_eq!(say(59, "a"), None);
        assert_eq!(say(2, "b").as_deref(), Some("b"));
        assert_eq!(say(60, "a").as_deref(), Some("a (and 2 more times before)"));
        assert_eq!(say(120, "a").as_deref(), Some("a"));
        let printed = (0..1000).filter(|n| say(121, &format!("line {n}")).is_some());
        assert_eq!(printed.count(), MAX_LINES - 1);
        assert_eq!(say(200, "later").as_deref(), Some("later"));
    }
}
