//! Platform-independent SCM lifecycle decisions; native reporting is in main.rs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Starting,
    Running,
    Stopping,
    Stopped,
}
#[derive(Clone, Copy, Debug)]
pub struct Report {
    pub phase: Phase,
    pub checkpoint: u32,
    pub failed: bool,
}
pub struct Lifecycle {
    report: Report,
}
impl Lifecycle {
    pub fn new() -> Self {
        Self {
            report: Report {
                phase: Phase::Starting,
                checkpoint: 1,
                failed: false,
            },
        }
    }
    pub fn current(&self) -> Report {
        self.report
    }
    pub fn transition(&mut self, phase: Phase) -> bool {
        if self.report.phase == phase {
            return true;
        }
        if !matches!(
            (self.report.phase, phase),
            (
                Phase::Starting,
                Phase::Running | Phase::Stopping | Phase::Stopped
            ) | (Phase::Running, Phase::Stopping | Phase::Stopped)
                | (Phase::Stopping, Phase::Stopped)
        ) {
            return false;
        }
        self.report.phase = phase;
        self.report.checkpoint = if matches!(phase, Phase::Starting | Phase::Stopping) {
            1
        } else {
            0
        };
        true
    }
    pub fn heartbeat(&mut self) -> Option<Report> {
        if !matches!(self.report.phase, Phase::Starting | Phase::Stopping) {
            return None;
        }
        self.report.checkpoint = self.report.checkpoint.saturating_add(1);
        Some(self.report)
    }
    pub fn finish(&mut self, succeeded: bool) -> Report {
        self.report.failed |= !succeeded;
        self.transition(Phase::Stopped);
        self.report
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn long_start_and_stop_advance_checkpoints_without_regressing_running() {
        let mut state = Lifecycle::new();
        assert_eq!(state.current().checkpoint, 1);
        assert_eq!(state.heartbeat().unwrap().checkpoint, 2);
        assert_eq!(state.heartbeat().unwrap().checkpoint, 3);
        assert!(state.transition(Phase::Running));
        assert_eq!(state.current().checkpoint, 0);
        assert!(state.heartbeat().is_none());
        assert!(!state.transition(Phase::Starting));
        assert_eq!(state.current().phase, Phase::Running);
        assert!(state.transition(Phase::Stopping));
        assert_eq!(state.heartbeat().unwrap().checkpoint, 2);
        assert!(!state.finish(true).failed);
        assert!(state.heartbeat().is_none());
        assert!(!state.transition(Phase::Running));
    }
    #[test]
    fn startup_or_runtime_failure_never_reports_success() {
        let mut startup = Lifecycle::new();
        assert!(startup.finish(false).failed);
        assert!(startup.finish(true).failed);
        let mut runtime = Lifecycle::new();
        runtime.transition(Phase::Running);
        let stopped = runtime.finish(false);
        assert_eq!(stopped.phase, Phase::Stopped);
        assert!(stopped.failed);
        assert_eq!(stopped.checkpoint, 0);
    }
}
