//! Numbers for operators, as a text file that Prometheus' node exporter reads
//! (its textfile collector). No tenant, stream or content is in it.
use std::fmt::Write;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Upper limits in milliseconds.
const DELAYS: [u64; 11] = [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000];

/// What a node counts since it started.
#[derive(Default)]
pub(crate) struct Counts {
    /// Commands that took effect here, from any client through any node.
    pub(crate) applied: u64,
    pub(crate) full: u64,
    pub(crate) busy: u64,
    pub(crate) unknown: u64,
    /// For commands that were sent to this node: one for each of `DELAYS`.
    within: [u64; DELAYS.len()],
    answered: u64,
    delay: Duration,
}

/// What a node is like now.
pub(crate) struct Now<'a> {
    pub(crate) node: u64,
    pub(crate) group: &'a str,
    pub(crate) leader: bool,
    pub(crate) term: u64,
    pub(crate) applied: u64,
    pub(crate) log_start: u64,
    pub(crate) voters: usize,
    pub(crate) waiting: usize,
    pub(crate) journal: Option<u64>,
    pub(crate) free: Option<u64>,
    pub(crate) low: Option<bool>,
    /// Unix time, or 0 for never.
    pub(crate) backup: Option<u64>,
}

impl Counts {
    /// A command that came to this node was answered after this time.
    pub(crate) fn committed(&mut self, delay: Duration) {
        for (limit, count) in DELAYS.iter().zip(&mut self.within) {
            *count += (delay <= Duration::from_millis(*limit)) as u64;
        }
        self.answered += 1;
        self.delay += delay;
    }

    pub(crate) fn text(&self, now: &Now<'_>) -> String {
        let group = now.group.replace('\\', "\\\\");
        let group = group.replace('"', "\\\"").replace('\n', "\\n");
        let labels = format!("group=\"{group}\",node=\"{}\"", now.node);
        let mut out = String::new();
        let mut add = |name: &str, kind: &str, help: &str, values: &[(&str, String)]| {
            let _ = writeln!(out, "# HELP atto_eventlog_{name} {help}");
            let _ = writeln!(out, "# TYPE atto_eventlog_{name} {kind}");
            for (more, value) in values {
                let (end, more) = more.split_once(',').unwrap_or((more, ""));
                let comma = if more.is_empty() { "" } else { "," };
                let _ = writeln!(
                    out,
                    "atto_eventlog_{name}{end}{{{labels}{comma}{more}}} {value}"
                );
            }
        };
        let clock = SystemTime::now().duration_since(UNIX_EPOCH);
        let clock = clock.unwrap_or_default().as_secs();
        let gauges = [
            (
                "written_seconds",
                "Unix time of these numbers.",
                Some(clock),
            ),
            ("leader", "1 if this node leads.", Some(now.leader as u64)),
            ("term", "Raft term.", Some(now.term)),
            (
                "applied_index",
                "Last log index that took effect here. A node is behind by the \
                 difference to the highest one in the group.",
                Some(now.applied),
            ),
            (
                "log_start_index",
                "Start of the Raft log that this node still has.",
                Some(now.log_start),
            ),
            (
                "voters",
                "Nodes whose votes count.",
                Some(now.voters as u64),
            ),
            (
                "waiting_commands",
                "Commands that wait for a majority.",
                Some(now.waiting as u64),
            ),
            ("journal_bytes", "Size of the journal.", now.journal),
            ("disk_free_bytes", "Free space on its disk.", now.free),
            (
                "disk_low",
                "1 if less than the reserve is free.",
                now.low.map(u64::from),
            ),
            (
                "backup_seconds",
                "Unix time of the last backup that was restored as a test, or 0.",
                now.backup,
            ),
        ];
        for (name, help, value) in gauges {
            if let Some(value) = value {
                add(name, "gauge", help, &[("", value.to_string())]);
            }
        }
        add(
            "commands_total",
            "counter",
            "Commands that took effect here since the start.",
            &[("", self.applied.to_string())],
        );
        let reasons = [
            (",reason=\"full\"", self.full),
            (",reason=\"busy\"", self.busy),
            (",reason=\"unknown\"", self.unknown),
        ];
        add(
            "not_committed_total",
            "counter",
            "Commands to this node without a result: no disk space, too many at once, \
             or no majority in time. The last ones can still take effect.",
            &reasons.map(|(reason, count)| (reason, count.to_string())),
        );
        let limits = DELAYS.map(|ms| format!("_bucket,le=\"{}\"", ms as f64 / 1000.0));
        let mut delays: Vec<(&str, String)> = limits
            .iter()
            .zip(self.within)
            .map(|(limit, count)| (&limit[..], count.to_string()))
            .collect();
        delays.push(("_bucket,le=\"+Inf\"", self.answered.to_string()));
        delays.push(("_sum", self.delay.as_secs_f64().to_string()));
        delays.push(("_count", self.answered.to_string()));
        add(
            "commit_seconds",
            "histogram",
            "Time from a command's arrival here until it took effect.",
            &delays,
        );
        out
    }
}

/// Replace the file, so that no one reads a part of it.
pub(crate) fn write(file: &Path, text: &str) -> std::io::Result<()> {
    let mut part = file.as_os_str().to_owned();
    // The collector ignores files with another ending.
    part.push(".part");
    std::fs::write(&part, text)?;
    std::fs::rename(part, file)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_is_what_prometheus_reads() {
        let mut counts = Counts {
            applied: 7,
            full: 2,
            ..Counts::default()
        };
        counts.committed(Duration::from_millis(7));
        counts.committed(Duration::from_secs(60));
        let now = Now {
            node: 3,
            group: "a\"b\\",
            leader: true,
            term: 4,
            applied: 9,
            log_start: 1,
            voters: 5,
            waiting: 0,
            journal: Some(4096),
            free: None,
            low: None,
            backup: Some(0),
        };
        let text = counts.text(&now);
        let labels = "group=\"a\\\"b\\\\\",node=\"3\"";
        for line in [
            format!("atto_eventlog_leader{{{labels}}} 1"),
            format!("atto_eventlog_applied_index{{{labels}}} 9"),
            format!("atto_eventlog_journal_bytes{{{labels}}} 4096"),
            format!("atto_eventlog_commands_total{{{labels}}} 7"),
            format!("atto_eventlog_not_committed_total{{{labels},reason=\"full\"}} 2"),
            "# TYPE atto_eventlog_commit_seconds histogram".into(),
            format!("atto_eventlog_commit_seconds_bucket{{{labels},le=\"0.005\"}} 0"),
            format!("atto_eventlog_commit_seconds_bucket{{{labels},le=\"0.01\"}} 1"),
            format!("atto_eventlog_commit_seconds_bucket{{{labels},le=\"10\"}} 1"),
            format!("atto_eventlog_commit_seconds_bucket{{{labels},le=\"+Inf\"}} 2"),
            format!("atto_eventlog_commit_seconds_sum{{{labels}}} 60.007"),
            format!("atto_eventlog_commit_seconds_count{{{labels}}} 2"),
        ] {
            assert!(text.lines().any(|one| one == line), "{line}\n{text}");
        }
        // What the system does not say is left out.
        assert!(!text.contains("disk_free_bytes") && !text.contains("disk_low"));
    }
}
