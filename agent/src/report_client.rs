//! HTTP client for posting a `FleetReport` to the control-plane cluster.
//!
//! The control plane only accepts writes on its current Raft leader (see
//! control-plane/internal/api). A follower answers `409 Conflict` with an
//! `X-Raft-Leader` header naming the leader's base URL (or no header if
//! the cluster hasn't elected one yet). This client starts from a
//! configured list of candidate control-plane URLs, round-robins through
//! them on connection failure, and follows the `X-Raft-Leader` hint on a
//! 409 so it converges on the real leader instead of retrying blindly.

use crate::findings::FleetReport;
use std::time::Duration;

pub struct ReportClient {
    candidates: Vec<String>,
    /// Index into `candidates` of the URL we believe is (or might be) the
    /// current leader -- sticky across calls so a steady-state agent
    /// doesn't re-discover the leader on every tick.
    preferred: usize,
}

#[derive(Debug)]
pub enum ReportOutcome {
    Accepted,
    /// Followed a leader hint and succeeded against it.
    AcceptedAfterRedirect { leader_url: String },
    /// Every candidate rejected or was unreachable this round.
    AllFailed,
}

impl ReportClient {
    pub fn new(candidates: Vec<String>) -> Self {
        assert!(!candidates.is_empty(), "need at least one control-plane URL");
        ReportClient {
            candidates,
            preferred: 0,
        }
    }

    fn try_post(&self, base_url: &str, report: &FleetReport) -> Result<PostResult, String> {
        let url = format!("{}/api/v1/report", base_url.trim_end_matches('/'));
        let resp = ureq::post(&url)
            .timeout(Duration::from_secs(5))
            .send_json(report);
        match resp {
            Ok(_) => Ok(PostResult::Accepted),
            Err(ureq::Error::Status(409, response)) => {
                let leader = response.header("X-Raft-Leader").map(str::to_string);
                Ok(PostResult::NotLeader { leader_hint: leader })
            }
            Err(ureq::Error::Status(code, _)) => Err(format!("unexpected status {code}")),
            Err(ureq::Error::Transport(t)) => Err(format!("transport error: {t}")),
        }
    }

    /// Attempt to deliver `report`, trying the sticky-preferred candidate
    /// first, following at most one leader hint, then falling back to
    /// round-robining every other known candidate.
    pub fn send(&mut self, report: &FleetReport) -> ReportOutcome {
        let n = self.candidates.len();
        for offset in 0..n {
            let idx = (self.preferred + offset) % n;
            let base = self.candidates[idx].clone();
            match self.try_post(&base, report) {
                Ok(PostResult::Accepted) => {
                    self.preferred = idx;
                    return ReportOutcome::Accepted;
                }
                Ok(PostResult::NotLeader { leader_hint: Some(leader) }) => {
                    match self.try_post(&leader, report) {
                        Ok(PostResult::Accepted) => {
                            if let Some(pos) = self.candidates.iter().position(|c| c == &leader) {
                                self.preferred = pos;
                            }
                            return ReportOutcome::AcceptedAfterRedirect { leader_url: leader };
                        }
                        _ => continue,
                    }
                }
                _ => continue,
            }
        }
        ReportOutcome::AllFailed
    }
}

enum PostResult {
    Accepted,
    NotLeader { leader_hint: Option<String> },
}
