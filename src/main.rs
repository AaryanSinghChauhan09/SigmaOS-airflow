#![forbid(unsafe_code)]
use clap::{Parser, Subcommand};
#[derive(Parser)]
#[command(name = "sigmaos-airflow", about = "SigmaOS Airflow DAG manager")]
struct Cli { #[command(subcommand)] cmd: Commands }
#[derive(Subcommand)]
enum Commands { List }
fn main() { let _cli = Cli::parse(); println!("SigmaOS Airflow: no DAGs configured."); }
