//! `atto-eventlog-net <directory>`; the directory holds `node.conf`.
use std::path::Path;

fn main() -> std::process::ExitCode {
    let Some(dir) = std::env::args()
        .nth(1)
        .filter(|_| std::env::args().len() == 2)
    else {
        eprintln!("usage: atto-eventlog-net <directory>");
        return std::process::ExitCode::from(2);
    };
    let error = match atto_eventlog_net::Config::read(Path::new(&dir)) {
        Ok(config) => atto_eventlog_net::serve(config),
        Err(error) => error,
    };
    eprintln!("stopped: {error}");
    std::process::ExitCode::FAILURE
}
