use std::path::Path;
use std::process::ExitCode;

const USAGE: &str = "usage:
  atto-eventlog-net DIRECTORY             run the node whose node.conf is there
  atto-eventlog-net members DIRECTORY     show the group; admin.conf is there
  atto-eventlog-net change DIRECTORY [add ID PEERS CLIENTS CERTIFICATE] [remove ID] [lost ID...]";

fn main() -> ExitCode {
    let words: Vec<String> = std::env::args().skip(1).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let result = match words[..] {
        ["members", dir] => atto_eventlog_net::show(Path::new(dir)),
        ["change", dir, ref rest @ ..] if !rest.is_empty() => {
            let rest: Vec<String> = rest.iter().map(|word| word.to_string()).collect();
            atto_eventlog_net::change(Path::new(dir), &rest)
        }
        [dir] if !["members", "change"].contains(&dir) => {
            let error = match atto_eventlog_net::Config::read(Path::new(dir)) {
                Ok(config) => atto_eventlog_net::serve(config),
                Err(error) => error,
            };
            Err(format!("stopped: {error}"))
        }
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(text) => {
            print!("{text}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
