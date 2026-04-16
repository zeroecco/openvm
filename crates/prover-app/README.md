# OpenVM Prover App

Standalone prover orchestration app for OpenVM.

This crate is intentionally separate from `cargo-openvm`. It provides:

- An HTTP API for submitting and tracking proof jobs
- A worker/agent mode for claiming and executing jobs
- Local shared-filesystem key and artifact caching
- Direct OpenVM SDK proving for `app` and `stark` jobs

## Scope

This first cut is a local/shared-filesystem orchestrator:

- Clients submit jobs that reference local paths for `.vmexe` and `openvm.toml`
- The API and agents are expected to see the same filesystem
- Jobs are persisted under a state directory
- Agents claim work through the API, similar to the Boundless prover pattern

It does **not** currently split a single OpenVM proof into distributed segment/join tasks. The
OpenVM SDK used here exposes whole-job proving entrypoints after the reset, so this app
orchestrates full proof jobs cleanly as a standalone service.

## Binaries

```bash
cargo run -p openvm-prover-app -- api --bind-addr 127.0.0.1:8081
cargo run -p openvm-prover-app -- agent --api-url http://127.0.0.1:8081 --capability any
```

Build with CUDA for GPU-backed workers:

```bash
cargo build --profile fast -p openvm-prover-app --features cuda
```

## Job Spec

Submit jobs with a JSON spec:

```json
{
  "kind": "stark",
  "exe_path": "/home/rich/openvm/openvm/release/fibonacci.vmexe",
  "openvm_toml_path": "/home/rich/openvm/fibonacci/openvm.toml",
  "stdin": [],
  "required_worker": "any",
  "max_attempts": 1
}
```

Then submit it:

```bash
cargo run -p openvm-prover-app -- submit --spec ./job.json
```

Check status:

```bash
cargo run -p openvm-prover-app -- status --id <job-id>
```
