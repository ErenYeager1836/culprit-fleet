//! Converts `culprit`'s internal (non-serializable-by-design) detection
//! types into the plain, versioned JSON wire format the control plane
//! understands. `culprit` itself has no reason to carry `serde::Serialize`
//! on types like `SuspicionFinding` (they're rendered as text/TUI widgets
//! in that crate, not shipped over a network) -- this module is the one
//! place in the fleet that bridges "culprit's real detection output" to
//! "a structured JSON POST body", which is the whole point of reusing
//! culprit as a library instead of re-implementing or screen-scraping it.

use culprit::metrics::ProcessMetrics;
use culprit::persistence::PersistenceAuditResult;
use culprit::suspicious::SuspicionFinding;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct PersistenceRefDto {
    pub kind: String,
    pub source_file: String,
    pub command: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SuspiciousFindingDto {
    pub pid: i32,
    pub comm: String,
    pub exe_path: Option<String>,
    pub score: u32,
    pub level: String,
    pub signals: Vec<String>,
    pub persistence: Vec<PersistenceRefDto>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TopProcessDto {
    pub pid: i32,
    pub comm: String,
    pub cpu_percent: Option<f64>,
    pub vm_rss_kb: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FleetReport {
    pub schema_version: u32,
    pub node: String,
    pub platform: String,
    pub timestamp_unix: u64,
    pub process_count: usize,
    pub blocked_count: usize,
    pub suspicious: Vec<SuspiciousFindingDto>,
    pub top_cpu: Vec<TopProcessDto>,
    pub top_mem: Vec<TopProcessDto>,
}

fn to_top_dto(m: &ProcessMetrics) -> TopProcessDto {
    TopProcessDto {
        pid: m.pid,
        comm: m.comm.clone(),
        cpu_percent: m.cpu_percent,
        vm_rss_kb: m.vm_rss_kb,
    }
}

fn to_suspicious_dto(
    finding: &SuspicionFinding,
    audits: &[PersistenceAuditResult],
) -> SuspiciousFindingDto {
    let persistence = audits
        .iter()
        .find(|a| a.pid == finding.pid)
        .map(|a| {
            a.references
                .iter()
                .map(|r| PersistenceRefDto {
                    kind: r.kind.label().to_string(),
                    source_file: r.source_file.clone(),
                    command: r.command.clone(),
                })
                .collect()
        })
        .unwrap_or_default();

    SuspiciousFindingDto {
        pid: finding.pid,
        comm: finding.comm.clone(),
        exe_path: finding.exe_path.clone(),
        score: finding.score,
        // SuspicionLevel/SuspicionSignal only derive Debug upstream (they
        // are rendered as TUI/CLI text there, never serialized) -- Debug
        // formatting is the faithful, lossless way to turn them into
        // readable JSON strings without re-deriving or forking culprit.
        level: format!("{:?}", finding.level),
        signals: finding.signals.iter().map(|s| format!("{s:?}")).collect(),
        persistence,
    }
}

/// Build one fleet report from a fresh sample. `node` is this agent's
/// configured identity; everything else is computed straight from
/// culprit's own ranking/suspicious/persistence-audit logic -- no
/// detection logic is reimplemented here.
pub fn build_report(
    node: String,
    platform: &'static str,
    metrics: &[ProcessMetrics],
    tcp_sockets: &[culprit::proc::net::TcpSocket],
    home_dir: Option<&str>,
) -> FleetReport {
    let suspicious_findings: Vec<SuspicionFinding> = metrics
        .iter()
        .filter_map(|m| culprit::suspicious::evaluate(m, tcp_sockets, home_dir))
        .collect();

    let persistence_entries = culprit::persistence::collect_real_entries(home_dir);
    let audits = culprit::persistence::audit(&suspicious_findings, &persistence_entries);

    let top_cpu = culprit::rank::top_by_cpu(metrics, 5)
        .into_iter()
        .map(to_top_dto)
        .collect();
    let top_mem = culprit::rank::top_by_mem(metrics, 5)
        .into_iter()
        .map(to_top_dto)
        .collect();
    let blocked_count = culprit::rank::blocked_processes(metrics).len();

    let timestamp_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);

    FleetReport {
        schema_version: 1,
        node,
        platform: platform.to_string(),
        timestamp_unix,
        process_count: metrics.len(),
        blocked_count,
        suspicious: suspicious_findings
            .iter()
            .map(|f| to_suspicious_dto(f, &audits))
            .collect(),
        top_cpu,
        top_mem,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use culprit::suspicious::{SuspicionLevel, SuspicionSignal};

    #[test]
    fn build_report_from_empty_sample_has_no_findings() {
        let report = build_report("test-node".into(), "linux", &[], &[], None);
        assert_eq!(report.node, "test-node");
        assert_eq!(report.process_count, 0);
        assert!(report.suspicious.is_empty());
        assert_eq!(report.schema_version, 1);
    }

    #[test]
    fn to_suspicious_dto_formats_level_and_signals_as_readable_strings() {
        let finding = SuspicionFinding {
            pid: 42,
            comm: "xmrig".into(),
            exe_path: Some("/tmp/.x/xmrig".into()),
            signals: vec![SuspicionSignal::KnownMinerName],
            score: 1,
            level: SuspicionLevel::Low,
        };
        let dto = to_suspicious_dto(&finding, &[]);
        assert_eq!(dto.pid, 42);
        assert_eq!(dto.level, "Low");
        assert_eq!(dto.signals, vec!["KnownMinerName".to_string()]);
        assert!(dto.persistence.is_empty());
    }

    #[test]
    fn to_suspicious_dto_attaches_matching_persistence_audit() {
        use culprit::persistence::{PersistenceEntry, PersistenceKind};

        let finding = SuspicionFinding {
            pid: 7,
            comm: "evil".into(),
            exe_path: Some("/opt/evil/payload".into()),
            signals: vec![],
            score: 3,
            level: SuspicionLevel::Medium,
        };
        let entries = vec![PersistenceEntry {
            kind: PersistenceKind::Cron,
            source_file: "/etc/crontab".into(),
            command: "/opt/evil/payload --daemonize".into(),
        }];
        let audits = culprit::persistence::audit(&[finding.clone()], &entries);
        let dto = to_suspicious_dto(&finding, &audits);
        assert_eq!(dto.persistence.len(), 1);
        assert_eq!(dto.persistence[0].kind, "cron");
    }
}
