//! culprit-fleet agent: runs on each monitored machine, samples it with
//! culprit's existing detection engine (reused as a git dependency, not
//! vendored), and periodically POSTs structured JSON findings to the
//! culprit-fleet control-plane cluster.

mod findings;
mod report_client;

use report_client::{ReportClient, ReportOutcome};
use std::time::Duration;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn main() {
    let node_name = env_or("AGENT_NODE_NAME", &hostname_fallback());
    let interval_secs: u64 = env_or("SAMPLE_INTERVAL_SECS", "10")
        .parse()
        .unwrap_or(10);
    let control_plane_urls: Vec<String> = env_or("CONTROL_PLANE_URLS", "http://localhost:8080")
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    eprintln!(
        "[culprit-fleet-agent] node={node_name} interval={interval_secs}s control_plane={control_plane_urls:?}"
    );

    let mut source = culprit::process_source::make_default_process_source();
    let caps = source.capabilities();
    eprintln!(
        "[culprit-fleet-agent] platform={} suspicious_heuristics={} persistence_audit={}",
        caps.platform_name, caps.has_suspicious_heuristics, caps.has_persistence_audit
    );

    let mut client = ReportClient::new(control_plane_urls);
    let home_dir = std::env::var("HOME").ok();

    // First tick primes rate-based fields (cpu%, io rate); discard it as
    // a report-worthy sample, same contract as culprit's own Sampler.
    let _ = source.tick();
    std::thread::sleep(Duration::from_millis(500));

    loop {
        let metrics = source.tick();
        let tcp_sockets = culprit::process::read_tcp_sockets();

        let report = findings::build_report(
            node_name.clone(),
            caps.platform_name,
            &metrics,
            &tcp_sockets,
            home_dir.as_deref(),
        );

        match client.send(&report) {
            ReportOutcome::Accepted => {
                eprintln!(
                    "[culprit-fleet-agent] reported {} processes ({} suspicious) -- accepted",
                    report.process_count,
                    report.suspicious.len()
                );
            }
            ReportOutcome::AcceptedAfterRedirect { leader_url } => {
                eprintln!(
                    "[culprit-fleet-agent] reported {} processes ({} suspicious) -- accepted by leader {leader_url} after redirect",
                    report.process_count,
                    report.suspicious.len()
                );
            }
            ReportOutcome::AllFailed => {
                eprintln!("[culprit-fleet-agent] WARNING: no control-plane node accepted this report (no leader reachable?)");
            }
        }

        std::thread::sleep(Duration::from_secs(interval_secs));
    }
}

fn hostname_fallback() -> String {
    std::fs::read_to_string("/etc/hostname")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "unknown-node".to_string())
}
