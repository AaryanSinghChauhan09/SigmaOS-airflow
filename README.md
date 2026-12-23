# SigmaOS-airflow

Minimal DAG runner for SigmaOS — data engineering component.

DAGs live in `$SIGMAOS_AIRFLOW_DAGS` (default
`~/.local/share/sigmaos/airflow/dags`) as directories containing an
executable `run.sh`. Run state is recorded under
`$SIGMAOS_AIRFLOW_STATE` (default `~/.local/state/sigmaos/airflow`).

## Usage

```bash
sigmaos-airflow list          # list available DAGs
sigmaos-airflow run NAME      # run a DAG
sigmaos-airflow status        # show recorded run state
sigmaos-airflow paths         # show DAG/state directories
```

## Build & Test

```sh
cargo build
cargo test
cargo clippy
```

## License

GPL-3.0-or-later

Part of the SigmaOS multi-repository component ecosystem.

## What's next

- Declared next milestone: Hardware and runtime integration
- Harden edge cases, extend differential tests against the reference behavior, and wire the component into the ISO image / dependent suites.
- Agent entry points: `AGENTS.md` (rules), `STATUS.md` (current state + fleet connections), `COMPONENT.toml` (contract), `wiki/` (full docs).

## See Also

- [SigmaOS-airbyte](https://github.com/AaryanSinghChauhan09/SigmaOS-airbyte) — data integration- [SigmaOS-nifi](https://github.com/AaryanSinghChauhan09/SigmaOS-nifi) — dataflow automation
