// SPDX-License-Identifier: GPL-3.0-or-later
//! SigmaOS-airflow — minimal DAG runner for SigmaOS.
//!
//! DAGs live in `$SIGMAOS_AIRFLOW_DAGS` (default
//! `~/.local/share/sigmaos/airflow/dags`) as directories containing an
//! executable `run.sh`. Run state is recorded under
//! `$SIGMAOS_AIRFLOW_STATE` (default `~/.local/state/sigmaos/airflow`).
#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

/// Errors for the airflow component.
#[derive(Debug, Error)]
pub enum AirflowError {
    /// The DAG name is invalid.
    #[error("invalid DAG name: {0}")]
    InvalidName(String),
    /// The DAG does not exist.
    #[error("DAG not found: {0}")]
    NotFound(String),
    /// The DAG has no runnable `run.sh`.
    #[error("DAG {0} has no run.sh")]
    MissingRunScript(String),
    /// Filesystem or process failure.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Result of a DAG run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStatus {
    /// `run.sh` exited 0.
    Success,
    /// `run.sh` exited non-zero.
    Failed,
}

/// Recorded state for a DAG.
#[derive(Debug, Clone)]
pub struct DagState {
    /// DAG name.
    pub name: String,
    /// Last run status.
    pub status: Option<RunStatus>,
    /// Unix timestamp of the last run.
    pub last_run: Option<u64>,
}

/// Validates a DAG name: `[a-zA-Z0-9_-]+`, no path separators.
pub fn valid_dag_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// Resolves the DAGs directory.
pub fn dags_dir() -> PathBuf {
    if let Some(d) = std::env::var_os("SIGMAOS_AIRFLOW_DAGS") {
        return PathBuf::from(d);
    }
    std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(dirs_home_data)
        .map(|h| h.join("sigmaos/airflow/dags"))
        .unwrap_or_else(|| PathBuf::from("dags"))
}

/// Resolves the state directory.
pub fn state_dir() -> PathBuf {
    if let Some(d) = std::env::var_os("SIGMAOS_AIRFLOW_STATE") {
        return PathBuf::from(d);
    }
    std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(dirs_home_state)
        .map(|h| h.join("sigmaos/airflow"))
        .unwrap_or_else(|| PathBuf::from("state"))
}

fn dirs_home_data() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .map(|h| h.join(".local/share"))
}

fn dirs_home_state() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .map(|h| h.join(".local/state"))
}

fn state_file(state: &Path, name: &str) -> PathBuf {
    state.join(format!("{name}.state"))
}

fn now_ts() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Lists DAG names (subdirectories containing `run.sh`).
pub fn list_dags(dags: &Path) -> Vec<String> {
    let mut names = Vec::new();
    if let Ok(rd) = fs::read_dir(dags) {
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() && p.join("run.sh").is_file() {
                if let Some(n) = p.file_name().and_then(|s| s.to_str()) {
                    names.push(n.to_string());
                }
            }
        }
    }
    names.sort();
    names
}

/// Reads recorded state for a DAG.
pub fn dag_state(state: &Path, name: &str) -> DagState {
    let f = state_file(state, name);
    let mut st = DagState {
        name: name.to_string(),
        status: None,
        last_run: None,
    };
    if let Ok(text) = fs::read_to_string(&f) {
        for line in text.lines() {
            if let Some(v) = line.strip_prefix("status=") {
                st.status = match v {
                    "success" => Some(RunStatus::Success),
                    "failed" => Some(RunStatus::Failed),
                    _ => None,
                };
            } else if let Some(v) = line.strip_prefix("last_run=") {
                st.last_run = v.parse().ok();
            }
        }
    }
    st
}

/// Runs a DAG's `run.sh` and records the outcome.
pub fn run_dag(dags: &Path, state: &Path, name: &str) -> Result<RunStatus, AirflowError> {
    if !valid_dag_name(name) {
        return Err(AirflowError::InvalidName(name.to_string()));
    }
    let dir = dags.join(name);
    if !dir.is_dir() {
        return Err(AirflowError::NotFound(name.to_string()));
    }
    let script = dir.join("run.sh");
    if !script.is_file() {
        return Err(AirflowError::MissingRunScript(name.to_string()));
    }
    let status = Command::new("bash")
        .arg(&script)
        .current_dir(&dir)
        .status()
        .map(|s| {
            if s.success() {
                RunStatus::Success
            } else {
                RunStatus::Failed
            }
        })
        .unwrap_or(RunStatus::Failed);
    fs::create_dir_all(state)?;
    let text = format!(
        "status={}\nlast_run={}\n",
        match status {
            RunStatus::Success => "success",
            RunStatus::Failed => "failed",
        },
        now_ts()
    );
    fs::write(state_file(state, name), text)?;
    Ok(status)
}

/// Backwards-compatible component handle (kept for existing callers/tests).
#[derive(Debug, Default)]
pub struct Component {
    initialised: bool,
}

impl Component {
    /// Create a new, uninitialised component.
    pub fn new() -> Self {
        Self::default()
    }

    /// Initialise the component.
    pub fn init(&mut self) -> Result<(), ComponentError> {
        self.initialised = true;
        Ok(())
    }

    /// Returns true if the component has been initialised.
    pub fn is_ready(&self) -> bool {
        self.initialised
    }

    /// Execute the component's primary operation.
    pub fn run(&self) -> Result<(), ComponentError> {
        if !self.initialised {
            return Err(ComponentError::NotInitialised);
        }
        Ok(())
    }

    /// Reset the component.
    pub fn reset(&mut self) {
        self.initialised = false;
    }
}

/// Error types retained for the compatibility component.
#[derive(Debug, Error)]
pub enum ComponentError {
    /// The component has not been initialised.
    #[error("component not initialised")]
    NotInitialised,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_names_aaa() {
        assert!(valid_dag_name("daily_etl"));
        assert!(valid_dag_name("job-1"));
        assert!(!valid_dag_name(""));
        assert!(!valid_dag_name("a/b"));
        assert!(!valid_dag_name("a b"));
        assert!(!valid_dag_name(".."));
    }

    #[test]
    fn list_dags_finds_run_scripts() {
        let tmp = std::env::temp_dir().join(format!("sigmaos-airflow-test-{}", std::process::id()));
        let dags = tmp.join("dags");
        fs::create_dir_all(dags.join("good")).unwrap();
        fs::write(dags.join("good/run.sh"), "#!/bin/sh\nexit 0\n").unwrap();
        fs::create_dir_all(dags.join("empty")).unwrap();
        let names = list_dags(&dags);
        assert_eq!(names, vec!["good".to_string()]);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn run_and_state_roundtrip() {
        let tmp = std::env::temp_dir().join(format!("sigmaos-airflow-run-{}", std::process::id()));
        let dags = tmp.join("dags");
        let state = tmp.join("state");
        fs::create_dir_all(dags.join("ok")).unwrap();
        fs::write(dags.join("ok/run.sh"), "#!/bin/sh\nexit 0\n").unwrap();
        fs::create_dir_all(dags.join("bad")).unwrap();
        fs::write(dags.join("bad/run.sh"), "#!/bin/sh\nexit 3\n").unwrap();

        assert_eq!(run_dag(&dags, &state, "ok").unwrap(), RunStatus::Success);
        assert_eq!(run_dag(&dags, &state, "bad").unwrap(), RunStatus::Failed);
        assert_eq!(dag_state(&state, "ok").status, Some(RunStatus::Success));
        assert_eq!(dag_state(&state, "bad").status, Some(RunStatus::Failed));
        assert!(dag_state(&state, "ok").last_run.is_some());
        assert!(matches!(
            run_dag(&dags, &state, "missing"),
            Err(AirflowError::NotFound(_))
        ));
        assert!(matches!(
            run_dag(&dags, &state, "../x"),
            Err(AirflowError::InvalidName(_))
        ));
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_dag_state_default() {
        let tmp =
            std::env::temp_dir().join(format!("sigmaos-airflow-state-{}", std::process::id()));
        let state = tmp.join("state");
        let dag_state = dag_state(&state, "nonexistent");
        assert_eq!(dag_state.name, "nonexistent");
        assert!(dag_state.status.is_none());
        assert!(dag_state.last_run.is_none());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_run_status_display() {
        assert_eq!(format!("{:?}", RunStatus::Success), "Success");
        assert_eq!(format!("{:?}", RunStatus::Failed), "Failed");
    }

    #[test]
    fn test_component_lifecycle() {
        let mut component = Component::new();
        assert!(!component.is_ready());
        assert!(component.run().is_err());

        component.init().unwrap();
        assert!(component.is_ready());
        assert!(component.run().is_ok());

        component.reset();
        assert!(!component.is_ready());
        assert!(component.run().is_err());
    }

    #[test]
    fn test_invalid_dag_names() {
        assert!(!valid_dag_name(""));
        assert!(!valid_dag_name("a/b"));
        assert!(!valid_dag_name("a b"));
        assert!(!valid_dag_name(".."));
        assert!(!valid_dag_name("a".repeat(65).as_str()));
        assert!(!valid_dag_name("a@b"));
        assert!(!valid_dag_name("a$b"));
    }

    #[test]
    fn test_valid_dag_names() {
        assert!(valid_dag_name("daily_etl"));
        assert!(valid_dag_name("job-1"));
        assert!(valid_dag_name("job_1"));
        assert!(valid_dag_name("job1"));
        assert!(valid_dag_name("JOB-1"));
    }
}
