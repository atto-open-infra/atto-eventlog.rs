//! Commits per second and delay, on five processes on this machine.
//! `cargo test --release --test speed -- --ignored --nocapture`
mod support;

use std::time::{Duration, Instant};
use support::*;

#[test]
fn node_process() {
    support::node_process();
}

#[test]
#[ignore = "a measurement, not a check"]
fn speed() {
    let cluster = Cluster::new(&["acme"], 4096);
    cluster.leader(&[1, 2, 3, 4, 5]);
    println!("| owners | commits per second | median ms | 99th percentile ms |");
    println!("|---|---|---|---|");
    for (round, owners) in [1, 8, 64, 256].into_iter().enumerate() {
        let cluster = &cluster;
        let work = |key: i64| {
            let mut owner = cluster.stream("acme", key);
            let (epoch, mut head) = owner.take().unwrap();
            let (start, mut delays) = (Instant::now(), vec![]);
            while start.elapsed() < Duration::from_secs(5) {
                let one = Instant::now();
                let done = add(&mut owner, epoch, head, &format!("op{head}")).unwrap();
                head = done.receipt().head;
                delays.push(one.elapsed());
            }
            delays
        };
        let mut delays: Vec<Duration> = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..owners)
                .map(|n| scope.spawn(move || work(round as i64 * 1000 + n)))
                .collect();
            let all = threads.into_iter().flat_map(|t| t.join().unwrap());
            all.collect()
        });
        delays.sort();
        let at = |part: usize| delays[delays.len() * part / 100].as_secs_f64() * 1000.0;
        let rate = delays.len() / 5;
        println!("| {owners} | {rate} | {:.1} | {:.1} |", at(50), at(99));
    }
    println!("\n| one owner, commands at once | commits per second | median ms |");
    println!("|---|---|---|");
    for (round, count) in [1, 4, 16, 64].into_iter().enumerate() {
        let mut owner = cluster.stream("acme", 9000 + round as i64);
        let (epoch, mut head) = owner.take().unwrap();
        let (start, mut delays) = (Instant::now(), vec![]);
        while start.elapsed() < Duration::from_secs(5) {
            let one = Instant::now();
            for done in add_each(&mut owner, epoch, head, count) {
                head = done.unwrap().receipt().head;
            }
            delays.push(one.elapsed());
        }
        delays.sort();
        let median = delays[delays.len() / 2].as_secs_f64() * 1000.0;
        let rate = delays.len() * count as usize / 5;
        println!("| {count} | {rate} | {median:.1} |");
    }
}
