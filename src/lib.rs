#![forbid(unsafe_code)]
//! SigmaOS Airflow integration: DAG and task lifecycle management.

use thiserror::Error;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Error)]
pub enum AirflowError {
    #[error("dag not found: {0}")]
    DagNotFound(String),
    #[error("task not found: {0} in dag {1}")]
    TaskNotFound(String, String),
    #[error("circular dependency detected")]
    CircularDependency,
    #[error("invalid schedule: {0}")]
    InvalidSchedule(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum TaskState {
    None,
    Queued,
    Running,
    Success,
    Failed,
    Skipped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AirflowTask {
    pub task_id: String,
    pub operator: String,
    pub dependencies: Vec<String>,
    pub state: TaskState,
    pub retries: u32,
}

impl AirflowTask {
    pub fn new(task_id: &str, operator: &str) -> Self {
        Self { task_id: task_id.to_string(), operator: operator.to_string(), dependencies: Vec::new(), state: TaskState::None, retries: 1 }
    }
    pub fn depends_on(&mut self, task_id: &str) { self.dependencies.push(task_id.to_string()); }
    pub fn mark_success(&mut self) { self.state = TaskState::Success; }
    pub fn mark_failed(&mut self) { self.state = TaskState::Failed; }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AirflowDag {
    pub dag_id: String,
    pub schedule: String,
    pub tasks: HashMap<String, AirflowTask>,
    pub is_paused: bool,
}

impl AirflowDag {
    pub fn new(dag_id: &str, schedule: &str) -> Result<Self, AirflowError> {
        let valid_schedules = ["@daily", "@hourly", "@weekly", "@monthly", "@yearly", "@once"];
        let is_cron = schedule.split_whitespace().count() == 5;
        if !valid_schedules.contains(&schedule) && !is_cron {
            return Err(AirflowError::InvalidSchedule(schedule.to_string()));
        }
        Ok(Self { dag_id: dag_id.to_string(), schedule: schedule.to_string(), tasks: HashMap::new(), is_paused: false })
    }
    pub fn add_task(&mut self, task: AirflowTask) { self.tasks.insert(task.task_id.clone(), task); }
    pub fn get_task(&self, task_id: &str) -> Result<&AirflowTask, AirflowError> {
        self.tasks.get(task_id).ok_or_else(|| AirflowError::TaskNotFound(task_id.to_string(), self.dag_id.clone()))
    }
    pub fn pause(&mut self) { self.is_paused = true; }
    pub fn unpause(&mut self) { self.is_paused = false; }
}

pub struct AirflowManager {
    dags: HashMap<String, AirflowDag>,
}

impl AirflowManager {
    pub fn new() -> Self { Self { dags: HashMap::new() } }
    pub fn register_dag(&mut self, dag: AirflowDag) { self.dags.insert(dag.dag_id.clone(), dag); }
    pub fn get_dag(&self, dag_id: &str) -> Result<&AirflowDag, AirflowError> {
        self.dags.get(dag_id).ok_or_else(|| AirflowError::DagNotFound(dag_id.to_string()))
    }
    pub fn list_dags(&self) -> Vec<&AirflowDag> { self.dags.values().collect() }
    pub fn active_dags(&self) -> Vec<&AirflowDag> { self.dags.values().filter(|d| !d.is_paused).collect() }
}

impl Default for AirflowManager { fn default() -> Self { Self::new() } }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_register_dag_aaa() {
        // Arrange
        let mut mgr = AirflowManager::new();
        let dag = AirflowDag::new("etl_pipeline", "@daily").unwrap();
        // Act
        mgr.register_dag(dag);
        // Assert
        assert!(mgr.get_dag("etl_pipeline").is_ok());
    }
    #[test]
    fn test_task_dependencies_aaa() {
        // Arrange
        let mut dag = AirflowDag::new("ml_pipeline", "@weekly").unwrap();
        let mut extract = AirflowTask::new("extract", "PythonOperator");
        let mut transform = AirflowTask::new("transform", "PythonOperator");
        // Act
        transform.depends_on("extract");
        dag.add_task(extract);
        dag.add_task(transform);
        // Assert
        let t = dag.get_task("transform").unwrap();
        assert_eq!(t.dependencies, vec!["extract"]);
    }
    #[test]
    fn test_pause_unpause_dag_aaa() {
        // Arrange
        let mut dag = AirflowDag::new("reporting", "@monthly").unwrap();
        // Act
        dag.pause();
        assert!(dag.is_paused);
        dag.unpause();
        // Assert
        assert!(!dag.is_paused);
    }
    #[test]
    fn test_invalid_schedule_aaa() {
        // Arrange / Act
        let result = AirflowDag::new("bad_dag", "not-a-schedule");
        // Assert
        assert!(matches!(result, Err(AirflowError::InvalidSchedule(_))));
    }
}
