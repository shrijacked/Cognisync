# Cognisync

[![CI](https://github.com/shrijacked/Cognisync/actions/workflows/ci.yml/badge.svg)](https://github.com/shrijacked/Cognisync/actions/workflows/ci.yml)

Cognisync is a filesystem-first workspace for research that an LLM helps maintain.

Sources, the wiki, reports, and operator state stay ordinary files. Cognisync indexes them, writes prompt packets, and files results back into the same tree. The model itself stays outside the framework: Codex, Claude, Gemini, or another agent CLI does the writing. Cognisync keeps the contract those tools share.

The checked-in example is [examples/research-garden](examples/research-garden). The longer command reference is [Operator Workflows](docs/operator-workflows.md).

## Install

```bash
python3 -m pip install -e .
cognisync init .
cognisync doctor --strict
```

`cognisync demo` writes a small garden you can read immediately. By default it lands in `examples/research-garden`. The tour is in [Demo Walkthrough](docs/demo-walkthrough.md).

## The workspace

```text
workspace/
├── AGENTS.md          # how an agent should treat this tree
├── log.md             # append-only record of important actions
├── raw/               # sources, kept as captured
├── wiki/              # compiled pages: sources, concepts, queries
├── outputs/           # reports, slides, exports, research jobs
├── prompts/           # packets an external model can run
└── .cognisync/        # manifests: index, graph, runs, access, jobs
```

`raw/` is the corpus. `wiki/` is the compiled reading surface, including `index.md`, `sources.md`, `concepts.md`, and `queries.md`. `outputs/` holds generated reports and the scratch space for a research run. `.cognisync/` is durable state: source and graph manifests, review decisions, run history, the job queue, and hosted-alpha credentials. Those manifests are the source of truth. The hosted HTTP server reads and updates the same files.

## The loop

```bash
cognisync ingest batch sources.json
cognisync review
cognisync compile --profile codex --strict
cognisync research "what changed in this corpus?" --profile codex --mode memo
cognisync maintain
```

Ingest copies sources into `raw/` and writes Markdown sidecars. Review turns the graph into a queue: concept pages to accept, entities to merge, conflicts to file, orphan pages to link. Compile plans the missing wiki work and writes a packet for an adapter profile. Research answers one question, cites the sources it used, and files the answer. Maintain applies the deterministic part of the review queue.

Scan, ingest, maintenance, and research also write a change summary under `outputs/reports/change-summaries/`. That file names what moved, which graph nodes were affected, and which summaries are worth refreshing.

```mermaid
flowchart LR
    A["raw sources"] --> B["scan, graph, review queue"]
    B --> C["compile packet"]
    C --> D["external model"]
    D --> E["wiki pages and reports"]
    E --> B
```

Batch ingest accepts URLs, sitemaps, PDFs, notebooks, dataset descriptors, image folders, and git repos. The manifest shape is in [Operator Workflows](docs/operator-workflows.md).

## Research

```bash
cognisync research "how do agent loops use memory?" --profile claude --mode memo --slides
cognisync research-step list --run latest
cognisync research-step dispatch --run latest --default-profile codex
cognisync research-step review --run latest --step build-paper-matrix --status approved --reviewer reviewer-1
cognisync research --resume latest
```

A research run writes a plan, a run manifest, an agent plan, per-step packets, and a checkpoint file under `outputs/reports/research-jobs/`. `research-step dispatch` runs the eligible steps in dependency order. `research-step dispatch --hosted` queues the remote-eligible steps as jobs. `research --resume latest` finalizes from an approved checkpoint without calling a model again. Passing `--profile` on resume is a deliberate rerun.

Answer modes are `wiki`, `report`, `memo`, `brief`, and `slides`. Validation fails the run for unknown citations, uncited claims, a missing top-level heading, or a contradiction the answer does not acknowledge.

Profiles such as `literature-review`, `repo-analysis`, and `contradiction-finding` change the intermediate notes. The default is a synthesis report.

## Review and export

`cognisync ui review --serve` builds a local dashboard from the same manifests: review queue, research runs, jobs, workers, and sync history. Pass `--actor-id` so browser actions use a real workspace role. Operator-only actions return 403 for a reviewer.

When a workspace has real runs, export turns them into files another system can train or share:

```bash
cognisync eval research
cognisync export jsonl
cognisync export finetune-bundle --provider-format openai-chat
cognisync export presentations
```

`cognisync improve research --profile codex` runs remediation on weak answers and refreshes the training bundle. The scanner ignores export and job directories, so those artifacts do not come back as sources.

## Hosted alpha

`cognisync control-plane serve` exposes the same manifests over HTTP for another process or machine. It is a local control plane for a team that already shares a workspace.

Issue short-lived tokens, and keep scopes inside the recipient's role:

```bash
cognisync control-plane issue-token local-operator \
  --scope control.read --scope jobs.run \
  --expires-in-hours 12 \
  --output-file token.json

cognisync share issue-peer-bundle remote-ops \
  --expires-in-hours 12 \
  --output-file remote-ops.json
```

A broad operator token or peer bundle with no expiry is refused. The error names the finding, the cause, and a safer command. `--allow-hosted-risk` records an explicit override in `.cognisync/control-plane.json` and in the notification inbox. The raw token is printed once for the operator who just created it. Reports, audit entries, and preflight payloads do not include the token or its hash.

Other checks at the moment of the action:

- Requested scopes must fit the recipient role. A viewer cannot receive `control.admin`.
- Hosted trust-policy edits, peer-bundle issuance, and worker release require a token with `control.admin`.
- Turning off HTTPS with no host allowlist is refused. With an allowlist, it still requires `--allow-hosted-risk`.
- Loopback HTTP is allowed for a server on the same machine.
- If saving a peer bundle fails after the token is created, that token is revoked.

`cognisync control-plane status` and `GET /api/status` show the current posture: long-lived tokens, permissive peer policy, expired worker sessions, claimed jobs whose worker is gone, and attached remotes that store a bearer token on disk.

A stuck worker stays in the report until you release it:

```bash
cognisync control-plane release-worker <worker-id> --requeue-active-jobs
```

Attached remotes keep the bearer token in `.cognisync/shared-workspace.json` because a later pull has to authenticate. Treat that file as a secret. Prefer a short expiry, keep the workspace directory private, and rotate the bundle when the remote is no longer trusted. The hardening report says the token is present and does not print it.

Alpha boundary: there is no SSO, no encrypted secret store, no tenant isolation, and no automatic shutdown of a remote worker. Research validation and filing stay on the workspace that owns the files.

A remote worker uses the token it was given:

```bash
cognisync worker remote \
  --server-url http://127.0.0.1:8766 \
  --token "$(jq -r .token token.json)" \
  --worker-id remote-a \
  --capability research
```

## Adapters

Cognisync ships presets for the Codex, Gemini, and Claude CLIs. A preset is a command template plus a profile name.

```bash
cognisync adapter install codex --profile codex
cognisync adapter install gemini --profile gemini
cognisync adapter install claude --profile claude
```

`cognisync run-packet prompts/compile-plan.md --profile codex --output-file outputs/reports/compile-pass.md` sends one packet through the profile you installed. Custom profiles can substitute `{workspace_root}`, `{prompt_file}`, and `{prompt_text}`.

## Where to go next

- [Operator Workflows](docs/operator-workflows.md) is the command reference.
- [Architecture](docs/architecture.md) is the component map.
- [Demo Walkthrough](docs/demo-walkthrough.md) reads the example garden in order.
- [Open Source Operations](docs/open-source-operations.md) is the release policy. The current source release is `v0.1.4`. PyPI is intentionally later.
- [Contributing](CONTRIBUTING.md), [Code of Conduct](CODE_OF_CONDUCT.md), and [Changelog](CHANGELOG.md).

## License

MIT
