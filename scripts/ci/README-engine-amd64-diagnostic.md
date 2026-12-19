# Investigating incomplete engine amd64 jobs

This probe does not publish anything or replace a release gate. Start with the failed
Actions job: a top-level failure with no terminal build step is **not** an OOM
diagnosis. Use the job annotation to distinguish runner loss from a confirmed
build-step error. Never infer the reason for an outage from a silent log.

## Read an existing run first

Fetch the job and its check annotations with read-only access, or use saved JSON.
`JOB_ID` is the Actions job ID. Read the job's `check_run_url` rather than assuming
its check-run ID happens to equal the job ID.

```sh
gh api "repos/arkflow-rs/arkflow/actions/jobs/${JOB_ID}" > job.json
CHECK_URL=$(jq -r .check_run_url job.json)
gh api --paginate --slurp "${CHECK_URL}/annotations" | jq 'add // []' > annotations.json
python3 scripts/ci/engine_amd64_diagnostic.py summarize \
  --job job.json --annotations annotations.json --event push --merge skipped
```

Set `--event pull_request` for a PR. Pass `--merge skipped` only if verified in
the same attempt; omit otherwise. A successful build or digest upload does not
prove a tag was published. Check the three manifest/inspect/sign jobs separately.
Publication at a former SHA does not prove that a moving tag points there today.

## Collect fresh evidence if needed

```sh
python3 scripts/ci/engine_amd64_diagnostic.py sample
python3 -m unittest discover -s scripts/ci -p 'test_engine_amd64_diagnostic.py' -v
```

To opt into a full build, manually dispatch **Engine amd64 diagnostic** on main.
It runs for at most 120 minutes and incurs hosted-runner time; it uses the same
engine Dockerfile, but its clean runner does not duplicate the release cleanup,
24 GiB swap setup, release labels, registry cache, PR cache or push. Comparisons
are observational, not a replay of any failed host. To collect valid time series
in the actual release job would require separate workflow approval/integration.
Only `contents: read` is granted; no registry login, shared cache export, upload,
tag or signature. A green diagnostic is not a release or proof of a fix.

JSON lines report elapsed wall time, available RAM, free/total swap, free space,
and visible counts of rustc/linker processes on the host. A single Dockerfile
instruction contains compile **and** link; counts observed every 15 seconds do
not identify an individual crate's link duration and short processes can be
missed. BuildKit may run multiple vertices concurrently. The exporter may not
appear on a cache-only build and no push duration exists. Null means unavailable,
not zero. A runner that dies before shipping logs may lose even its last
heartbeat. No commands, process arguments, environment variables, Docker logs,
registry credentials, or raw error text are emitted. Inspect standard CI for
compiler diagnostics; this probe reports the first build's exit code, never retries.

## Evidence used in the initial investigation

| Source | Engine / amd64 | Digest and publication in this run |
| --- | --- | --- |
| [main 4611ac15, successful control](https://github.com/arkflow-rs/arkflow/actions/runs/50121441071/job/154544375224) | Build and upload succeeded | [Engine manifest inspection](https://github.com/arkflow-rs/arkflow/actions/runs/50121441071/job/154608823573) showed `ghcr.io/arkflow-rs/arkflow:main` with digest `sha256:b04e4fd4e2452d07ff9ae9e16f460a0954e9735993fe822472a65b90a3e457b6`. All 3 manifest/sign jobs completed. |
| [main 7a73d8e2](https://github.com/arkflow-rs/arkflow/actions/runs/50200596211/job/154820675643) | Runner lost, 53m; last completed: metadata. Build step in progress at last report. | Engine amd64 digest upload not confirmed; other five builds passed; manifest merge skipped. |
| [#1512](https://github.com/arkflow-rs/arkflow/actions/runs/50216321823/job/154873110859) | Runner lost, 1h19m05s; same last completed step. | PR, cache-only: no release digest or tags expected. |
| [#1508](https://github.com/arkflow-rs/arkflow/actions/runs/50216336674/job/154872864014) | Runner lost, 1h17m04s; same last completed step. | PR, cache-only: no release digest or tags expected. |
| [#1503 rerun](https://github.com/arkflow-rs/arkflow/actions/runs/50186794566/job/154819501153) | Engine and all other matrix builds passed. | PR, cache-only; successful retry does not imply release or prove why the prior runner disconnected. |

The three losses occurred after the workflow reported successful disk cleanup,
swap setup and metadata extraction. The remaining five matrix builds succeeded
in each run. Host failure mechanism and exact compiler/linker phase are unknown.
