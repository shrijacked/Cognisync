# Cognisync Handoff Audit

Updated: 2026-12-17
Workspace: `/Users/owlxshri/Desktop/personal projects/Cognisync`
Branch: `main`
Remote sync state: hosted hardening v2 and the README rewrite land on `main` in the commit that adds this handoff.

## Why This File Exists

This handoff is the map for the next agent or human continuing Cognisync.

The previous audit was accurate when it was written, but the repository has moved past it. It still pointed at "push routed dispatch" and "build multi-agent orchestration" as next steps. Those are now shipped. Leaving that stale map in place would make the next worker waste time rebuilding already-landed features.

## Current Product Definition

Cognisync is a local-first research operating system.

It ingests raw artifacts, turns them into a cited Markdown corpus, lets agents and remote workers operate on durable manifests and research-step packets, then files reports, reviews, sync bundles, training artifacts, and operator state back into the same workspace.

The filesystem is still the source of truth. The hosted-alpha layer and review UI are control surfaces over that state, not a second database.

## Current Verification Baseline

Verified in this workspace on 2026-12-17:

```bash
PYTHONPYCACHEPREFIX=/tmp/cognisync-pyc python3 -m unittest discover -s tests -q -b
PYTHONPYCACHEPREFIX=/tmp/cognisync-pyc python3 -m compileall -q src tests
```

Result:

```text
Ran 205 tests in 50.167s
OK
compileall passed
```

Also verified:

```bash
PYTHONPYCACHEPREFIX=/tmp/cognisync-pyc python3 -m compileall src tests
```

Result: passed.

## Current Git State

```text
main...origin/main
previous HEAD: ed2ccae docs: describe research operator review ui
this commit: hosted hardening v2, README rewrite, and this handoff
```

Recent milestones on `main`:

```text
ed2ccae docs: describe research operator review ui
7247a87 feat: add research actions to review ui
97cafb4 feat: surface research runs in review ui
b861ec2 docs: plan review ui research operator loop
035082e feat: add hosted research review and reconcile APIs
38861c7 feat: reconcile reviewed research runs
9e364f0 feat: add hosted hardening status report
317021c chore: align release version metadata
875d8c6 feat: add graph change intelligence summaries
f7903b3 feat: ingest notebooks datasets and image folders
f4efbab feat: queue hosted research step jobs
96bdbd2 feat: add research agent plan manifests
```

## What Is Already Shipped

### Research Runtime And Multi-Agent Orchestration

The old audit said this was the largest remaining gap. Current `main` has since shipped the first serious version:

- first-class `agent-plan.json` and `agent-plan.md`
- stable research-step assignment ids
- agent roles, worker capabilities, validation rules, review paths, and adapter defaults
- `cognisync research-step list|run|dispatch|review`
- local dependency-ordered dispatch
- hosted `research_step` jobs through the normal queue
- assignment-linked checkpoint state
- remote-worker execution against mirrored workspaces
- dispatch history and durable dispatch manifests
- hosted research-run status APIs
- hosted research-step review APIs
- hosted research resume APIs
- checkpoint-based reconciliation through `cognisync research --resume`

Key files:

- `src/cognisync/research.py`
- `src/cognisync/jobs.py`
- `src/cognisync/control_plane.py`
- `src/cognisync/remote_worker.py`
- `tests/test_runtime_contracts.py`
- `tests/test_control_plane.py`

### Review And Operator UX

The review UI is now more than a static graph dashboard.

It surfaces research-run readiness, assignment state, step-output links, reconcile blockers, operator-only finalize actions, profile rerun actions, and reviewer/operator research-step review decisions.

Key files:

- `src/cognisync/review_ui.py`
- `tests/test_review_ui.py`
- `docs/review-ui-research-operator-plan.md`

### Ingest Expansion

The old audit listed notebooks, dataset descriptors, and image-folder ingest as remaining obvious gaps. Current `main` has shipped them.

Supported local-first ingest paths now include:

- `cognisync ingest notebook`
- `cognisync ingest dataset`
- `cognisync ingest image-folder`
- batch manifest support for those kinds
- scanner/source-manifest support for `notebook`, `dataset`, and `image_folder`

Key files:

- `src/cognisync/ingest.py`
- `src/cognisync/scanner.py`
- `src/cognisync/corpus.py`
- `tests/test_ingest_expanded.py`
- `docs/ingest-gaps-plan.md`

### Graph Change Intelligence

Change summaries now do the job the old audit wanted next.

They include changed artifacts, affected graph nodes, and recompilation suggestions derived from source fingerprints, source groups, graph node signatures, incident edges, and compile-plan tasks.

Key files:

- `src/cognisync/change_summaries.py`
- `src/cognisync/planner.py`
- `tests/test_runtime_contracts.py`
- `tests/test_planner_and_linter.py`
- `docs/graph-change-intelligence-plan.md`

### Hosted-Alpha Foundations

The hosted layer has moved from "queue exists" to "operator loop exists":

- scoped tokens with expiry
- invite and peer lifecycle flows
- shared workspace trust policy
- attached remote lifecycle
- recurring scheduler subscriptions
- worker leases and worker capability routing
- detached mirrored workers
- sync refresh before hosted jobs
- HTTP job enqueue, dispatch, complete, and fail endpoints
- hosted read/write endpoints for review, access, collaboration, sharing, connectors, notifications, audit, usage, and research review/reconcile work
- hosted hardening posture reporting through CLI and `/api/status`

Key files:

- `src/cognisync/control_plane.py`
- `src/cognisync/hosted_hardening.py`
- `src/cognisync/jobs.py`
- `src/cognisync/sharing.py`
- `tests/test_control_plane.py`
- `docs/hosted-hardening-plan.md`

### Release Metadata

The old audit flagged version drift. Current `main` fixed it:

- `pyproject.toml` version is `0.1.4`
- `src/cognisync/__init__.py` version is `0.1.4`
- release docs include `docs/releases/v0.1.4.md`
- regression coverage exists in `tests/test_release_metadata.py`

## Current System Map

```mermaid
flowchart TD
    A["raw artifacts"] --> B["scanner and source manifest"]
    B --> C["graph manifest and review queue"]
    C --> D["compile plan and change summary"]
    D --> E["research plan and agent-plan artifacts"]
    E --> F["research-step packets and assignments"]
    F --> G["local dispatch or hosted research_step jobs"]
    G --> H["remote workers and mirrored workspaces"]
    H --> I["checkpointed step outputs"]
    I --> J["review UI or hosted review APIs"]
    J --> K["research --resume reconciliation"]
    K --> L["filed reports, wiki pages, exports, and training bundles"]
```

## What Shipped After The Previous Handoff

Hosted hardening v2 is implemented. The plan is `docs/hosted-hardening-v2-plan.md`.

- action preflight for token issuance, peer bundles, trust policy, and control-plane binds
- role-scoped tokens, with `control.admin` required for the hosted admin mutations that widen access
- expiry required for broad operator tokens and broad peer bundles unless `--allow-hosted-risk` is explicit and audited
- expired worker sessions and stuck claimed jobs reported with a release-and-requeue command
- plaintext attached-remote tokens reported without rendering the secret
- peer-bundle token rollback if the shared-workspace write fails
- README rewritten as the operator introduction

## What Still Matters Next

Do not start another hardening pass that repeats v2.

The hosted layer is still alpha. The honest remaining boundary is product scope, not a missing check:

- no SSO or encrypted secret store
- attached remote tokens remain plaintext in `.cognisync/shared-workspace.json`
- validation and filing stay local
- stuck workers are reported and released by command, not shut down automatically

A later milestone should start from a new operator problem, with its own plan, rather than from this list.

## Do Not Rebuild These

Do not start a new implementation for:

- research-step assignment ids
- hosted `research_step` jobs
- `research-step dispatch --hosted`
- checkpoint-based research reconciliation
- hosted research review APIs
- Research Operator UI actions
- notebook, dataset, or image-folder ingest
- graph change-summary affected-node sections
- release metadata alignment
- hosted action preflight, role-scoped token issuance, and `control.admin` on hosted admin mutations
- peer-bundle expiry, insecure-policy guardrails, worker recovery findings, and plaintext remote-token findings

Those are already present and tested.

## Suggested Read Order For The Next Worker

1. `README.md`
2. `CHANGELOG.md`
3. `docs/operator-workflows.md`
4. `docs/architecture.md`
5. `docs/hosted-hardening-plan.md`
6. `src/cognisync/control_plane.py`
7. `src/cognisync/hosted_hardening.py`
8. `src/cognisync/jobs.py`
9. `src/cognisync/research.py`
10. `src/cognisync/review_ui.py`
11. `tests/test_control_plane.py`
12. `tests/test_runtime_contracts.py`
13. `tests/test_review_ui.py`

## Recommended Next Action

Read `README.md` first. Hosted hardening v2 is on `main`. Do not re-plan or re-implement it.

If the next task is a new behavior change, write the plan before coding. The hosted layer still touches auth, remote execution, sync import/export, role gates, and worker leases.
