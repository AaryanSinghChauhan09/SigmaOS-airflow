#![forbid(unsafe_code)]
//! sigmaos-airflow — DAG runner CLI for SigmaOS.

use airflow::{dag_state, dags_dir, list_dags, run_dag, state_dir};
use clap::{Parser, Subcommand};
use std::process::exit;

#[derive(Parser)]
#[command(name = "sigmaos-airflow", about = "Minimal DAG runner for SigmaOS")]
struct Cli {
    #[command(subcommand)]
    cmd: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// List available DAGs
    List,
    /// Run a DAG by name
    Run { name: String },
    /// Show recorded state for all DAGs
    Status,
    /// Show DAG/state directories
    Paths,
}

fn main() {
    let cli = Cli::parse();
    let dags = dags_dir();
    let state = state_dir();
    match cli.cmd {
        Commands::List => {
            let names = list_dags(&dags);
            if names.is_empty() {
                println!("no DAGs found in {}", dags.display());
            }
            for n in names {
                println!("  {n}");
            }
        }
        Commands::Run { name } => match run_dag(&dags, &state, &name) {
            Ok(s) => println!("{name}: {s:?}"),
            Err(e) => {
                eprintln!("sigmaos-airflow: {e}");
                exit(1);
            }
        },
        Commands::Status => {
            for n in list_dags(&dags) {
                let st = dag_state(&state, &n);
                println!(
                    "  {n:24} status={:?} last_run={}",
                    st.status,
                    st.last_run
                        .map(|t| t.to_string())
                        .unwrap_or_else(|| "never".into())
                );
            }
        }
        Commands::Paths => {
            println!("dags:  {}", dags.display());
            println!("state: {}", state.display());
        }
    }
}
