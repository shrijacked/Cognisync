from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

from cognisync.notifications import build_notification_manifest
from cognisync.sharing import load_shared_workspace_manifest
from cognisync.utils import utc_timestamp
from cognisync.workspace import Workspace


MAX_RENDERED_FINDINGS = 12
STALE_WORKER_THRESHOLD = timedelta(minutes=15)
SEVERITY_RANK = {"high": 0, "medium": 1, "info": 2}
BROAD_OPERATOR_SCOPES = {
    "connectors.sync",
    "control.admin",
    "jobs.claim",
    "jobs.run",
    "scheduler.run",
    "sync.export",
}


def build_hosted_hardening_report(
    workspace: Workspace,
    control_plane_payload: Optional[Dict[str, object]] = None,
) -> Dict[str, object]:
    control_payload = (
        control_plane_payload
        if control_plane_payload is not None
        else _read_json(workspace.control_plane_manifest_path)
    )
    sharing_payload = load_shared_workspace_manifest(workspace)
    worker_payload = _read_json(workspace.worker_registry_path)
    queue_payload = _read_json(workspace.job_queue_manifest_path)
    notification_payload = build_notification_manifest(workspace)

    findings: List[Dict[str, object]] = []
    findings.extend(_token_findings(workspace, _as_list(control_payload.get("tokens", []))))
    findings.extend(_trust_policy_findings(workspace, sharing_payload))
    findings.extend(_worker_findings(workspace, worker_payload))
    findings.extend(_worker_session_findings(workspace))
    findings.extend(_stuck_job_findings(workspace))
    findings.extend(_remote_token_findings(workspace, sharing_payload))
    findings.extend(_queue_findings(workspace, queue_payload))
    findings.extend(_notification_findings(workspace, notification_payload))
    findings = _sorted_findings(findings)

    counts_by_severity: Dict[str, int] = {}
    for finding in findings:
        severity = str(finding.get("severity", "info"))
        counts_by_severity[severity] = counts_by_severity.get(severity, 0) + 1

    status = "ok"
    if findings:
        status = "attention"
    return {
        "schema_version": 1,
        "generated_at": utc_timestamp(),
        "status": status,
        "summary": {
            "finding_count": len(findings),
            "counts_by_severity": dict(
                sorted(counts_by_severity.items(), key=lambda item: SEVERITY_RANK.get(item[0], 99))
            ),
            "high_count": counts_by_severity.get("high", 0),
            "medium_count": counts_by_severity.get("medium", 0),
            "info_count": counts_by_severity.get("info", 0),
        },
        "findings": findings,
    }


def render_hosted_hardening_report(report: Dict[str, object]) -> str:
    summary = dict(report.get("summary", {}))
    findings = list(report.get("findings", []))
    lines = [
        "## Hosted Hardening",
        "",
        f"- Status: `{report.get('status', 'ok')}`",
        f"- Findings: `{summary.get('finding_count', 0)}`",
        f"- High findings: `{summary.get('high_count', 0)}`",
        f"- Medium findings: `{summary.get('medium_count', 0)}`",
    ]
    if not findings:
        lines.extend(["", "No hosted-alpha hardening findings detected."])
        return "\n".join(lines)

    lines.extend(["", "### Findings", ""])
    for finding in findings[:MAX_RENDERED_FINDINGS]:
        lines.append(
            "- "
            f"`{finding.get('severity', 'info')}` "
            f"`{finding.get('finding_id', '')}` "
            f"{finding.get('title', '')}"
        )
        lines.append(f"  path: `{finding.get('path', '')}`")
        recommendation = str(finding.get("recommendation", "")).strip()
        if recommendation:
            lines.append(f"  recommendation: {recommendation}")
    omitted = len(findings) - MAX_RENDERED_FINDINGS
    if omitted > 0:
        lines.append(f"- ... {omitted} more hosted hardening finding(s) omitted")
    return "\n".join(lines)


class HostedActionBlocked(RuntimeError):
    def __init__(self, preflight: Dict[str, object]) -> None:
        self.preflight = preflight
        super().__init__(str(preflight.get("message", "Hosted action blocked.")))


def build_hosted_action_preflight(
    workspace: Workspace,
    action: str,
    candidate: Optional[Dict[str, object]] = None,
) -> Dict[str, object]:
    normalized_action = str(action or "").strip()
    safe_candidate = _sanitize_candidate(candidate)
    blocking, warnings, safer_command, problem, cause, fix = _preflight_for_action(
        workspace,
        normalized_action,
        safe_candidate,
    )
    return _preflight_decision(
        action=normalized_action,
        blocking=blocking,
        warnings=warnings,
        safer_command=safer_command,
        allow_hosted_risk=bool(safe_candidate.get("allow_hosted_risk", False)),
        problem=problem,
        cause=cause,
        fix=fix,
    )


def enforce_hosted_action_preflight(
    workspace: Workspace,
    action: str,
    candidate: Optional[Dict[str, object]] = None,
    allow_hosted_risk: bool = False,
) -> Dict[str, object]:
    payload = dict(candidate or {})
    payload["allow_hosted_risk"] = bool(allow_hosted_risk)
    preflight = build_hosted_action_preflight(workspace, action, payload)
    if str(preflight.get("status", "")) == "block":
        raise HostedActionBlocked(preflight)
    return preflight


def _preflight_for_action(
    workspace: Workspace,
    action: str,
    candidate: Dict[str, object],
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]], str, str, str, str]:
    if action == "issue_token":
        return _token_preflight(candidate, bundle=False)
    if action == "issue_peer_bundle":
        return _token_preflight(candidate, bundle=True)
    if action == "set_trust_policy":
        return _trust_policy_preflight(candidate)
    if action == "bind_control_plane":
        return _bind_preflight(workspace, candidate)
    if action == "release_worker":
        return _release_preflight(candidate)
    return (
        [
            _preflight_finding(
                finding_id=f"hosted-action-unknown:{action or 'missing'}",
                title="Unknown hosted action.",
                detail="The preflight layer does not recognize this action.",
                recommendation="Use issue_token, issue_peer_bundle, set_trust_policy, bind_control_plane, or release_worker.",
                overridable=False,
            )
        ],
        [],
        "",
        "Refused to run an unknown hosted action.",
        f"Action '{action}' is not part of the hosted preflight contract.",
        "Call a supported hosted action.",
    )


def _token_preflight(
    candidate: Dict[str, object],
    bundle: bool,
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]], str, str, str, str]:
    principal_id = str(candidate.get("principal_id") or candidate.get("peer_id") or "unknown").strip() or "unknown"
    role = str(candidate.get("role", "")).strip().lower() or "viewer"
    scopes = {str(item).strip() for item in _as_list(candidate.get("scopes", [])) if str(item).strip()}
    allowed = _role_allowed_scopes(role)
    expires_in_hours = candidate.get("expires_in_hours")
    has_expiry = expires_in_hours is not None and str(expires_in_hours).strip() != ""
    blocking: List[Dict[str, object]] = []
    warnings: List[Dict[str, object]] = []
    disallowed = sorted(scope for scope in scopes if scope not in allowed)
    subject = "peer bundle" if bundle else "control-plane token"
    safer_scopes = sorted(scopes & allowed) or sorted(allowed & {"control.read"}) or ["control.read"]
    scope_flags = " ".join(f"--scope {scope}" for scope in safer_scopes)
    if bundle:
        safer_command = f"cognisync share issue-peer-bundle {principal_id} --expires-in-hours 12 {scope_flags}".strip()
    else:
        safer_command = (
            f"cognisync control-plane issue-token {principal_id} --expires-in-hours 12 {scope_flags}".strip()
        )
    if disallowed:
        finding_id = f"{'peer-bundle' if bundle else 'token'}-role-scope-mismatch:{principal_id}"
        blocking.append(
            _preflight_finding(
                finding_id=finding_id,
                title=f"Requested scopes are outside the {role} role.",
                detail=f"Scopes {', '.join(disallowed)} are not allowed for role {role}.",
                recommendation=f"Grant a stronger role first, or request only: {', '.join(sorted(allowed))}.",
                overridable=False,
            )
        )
        return (
            blocking,
            warnings,
            safer_command,
            f"Refused to issue a {subject} for '{principal_id}'.",
            (
                f"Requested scopes are outside the {role} role: {', '.join(disallowed)}. "
                f"Finding: {finding_id}."
            ),
            f"Grant a stronger role first, or request only these scopes: {', '.join(sorted(allowed))}.",
        )
    broad = role == "operator" and bool(scopes & BROAD_OPERATOR_SCOPES)
    if broad and not has_expiry:
        finding_id = f"{'peer-bundle-no-expiry' if bundle else 'token-operator-no-expiry'}:{principal_id}"
        blocking.append(
            _preflight_finding(
                finding_id=finding_id,
                title=f"Broad {subject} has no expiry.",
                detail="Hosted mutation scopes should be time-bounded before they leave the operator's machine.",
                recommendation=safer_command,
                overridable=True,
            )
        )
        return (
            blocking,
            warnings,
            safer_command,
            f"Refused to issue a broad {subject} for '{principal_id}' without an expiry.",
            (
                "The requested scopes include hosted mutation authority and expires_in_hours is missing. "
                f"Finding: {finding_id}."
            ),
            safer_command,
        )
    if not has_expiry:
        warnings.append(
            _preflight_finding(
                finding_id=f"{'peer-bundle' if bundle else 'token'}-no-expiry:{principal_id}",
                title=f"{subject.capitalize()} has no expiry.",
                detail="A bounded token is safer if this credential will be copied to another machine.",
                recommendation=safer_command,
                overridable=False,
            )
        )
    return (
        blocking,
        warnings,
        safer_command,
        "",
        "",
        safer_command,
    )


def _trust_policy_preflight(
    candidate: Dict[str, object],
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]], str, str, str, str]:
    require_secure = bool(candidate.get("require_secure_control_plane", True))
    hosts = [str(item).strip() for item in _as_list(candidate.get("allowed_control_plane_hosts", [])) if str(item).strip()]
    allow_remote = bool(candidate.get("allow_remote_workers", True))
    max_role = str(candidate.get("max_peer_role", "operator")).strip().lower() or "operator"
    capabilities = [str(item).strip() for item in _as_list(candidate.get("allowed_peer_capabilities", [])) if str(item).strip()]
    blocking: List[Dict[str, object]] = []
    warnings: List[Dict[str, object]] = []
    safer_command = (
        "cognisync share set-policy --require-secure-control-plane "
        "--max-peer-role reviewer --allow-peer-capability jobs.remote"
    )
    if not require_secure and not hosts:
        finding_id = "trust-policy-insecure-open-hosts"
        blocking.append(
            _preflight_finding(
                finding_id=finding_id,
                title="Insecure control-plane policy has no host allowlist.",
                detail="Disabling HTTPS without an allowlist would permit any host, and an override alone is too broad.",
                recommendation="Keep HTTPS required, or set --allow-control-plane-host for each intended host before overriding.",
                overridable=False,
            )
        )
        return (
            blocking,
            warnings,
            safer_command,
            "Refused to allow insecure control-plane URLs without a host allowlist.",
            f"An override alone would permit any host. Finding: {finding_id}.",
            "Keep --require-secure-control-plane, or set --allow-control-plane-host for each intended host and then pass --allow-hosted-risk.",
        )
    if not require_secure:
        finding_id = "trust-policy-insecure-control-plane"
        blocking.append(
            _preflight_finding(
                finding_id=finding_id,
                title="Shared-workspace policy would allow insecure control-plane URLs.",
                detail="Remote peers and attached remotes could use non-HTTPS control-plane URLs.",
                recommendation="Keep --require-secure-control-plane unless this host allowlist is intentional.",
                overridable=True,
            )
        )
    if allow_remote and not capabilities:
        warnings.append(
            _preflight_finding(
                finding_id="trust-policy-peer-capabilities-any",
                title="Remote workers stay allowed without a peer capability allowlist.",
                detail="Accepted peers can request any supported peer capability.",
                recommendation="Set explicit --allow-peer-capability values.",
                overridable=False,
            )
        )
    if allow_remote and max_role == "operator":
        warnings.append(
            _preflight_finding(
                finding_id="trust-policy-max-peer-role-operator",
                title="Shared-workspace policy permits operator peers.",
                detail="Operator peers can mutate queue, sharing, and control-plane state when granted matching scopes.",
                recommendation="Lower --max-peer-role to reviewer unless remote operators are intentional.",
                overridable=False,
            )
        )
    if blocking:
        return (
            blocking,
            warnings,
            safer_command,
            "Refused to disable the HTTPS requirement for the shared control plane.",
            "Remote peers could use non-HTTPS control-plane URLs. Finding: trust-policy-insecure-control-plane.",
            "Keep --require-secure-control-plane, or rerun with --allow-hosted-risk after the host allowlist is set.",
        )
    return blocking, warnings, safer_command, "", "", safer_command


def _bind_preflight(
    workspace: Workspace,
    candidate: Dict[str, object],
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]], str, str, str, str]:
    url = str(candidate.get("url", "")).strip()
    parsed = urlparse(url)
    scheme = (parsed.scheme or "").strip().lower()
    host = (parsed.hostname or "").strip().lower()
    safer_command = f"cognisync share bind-control-plane https://{host or 'control.example.test'}/api"
    if scheme not in {"http", "https"} or not host:
        finding_id = "bind-control-plane-invalid-url"
        return (
            [
                _preflight_finding(
                    finding_id=finding_id,
                    title="Control-plane URL is not usable.",
                    detail="Published control-plane URLs must be http or https and include a host.",
                    recommendation=safer_command,
                    overridable=False,
                )
            ],
            [],
            safer_command,
            "Refused to bind a control-plane URL.",
            f"URL '{url}' is not an http or https URL with a host. Finding: {finding_id}.",
            safer_command,
        )
    if scheme == "https" or _is_loopback_host(host):
        warnings: List[Dict[str, object]] = []
        if scheme == "http":
            warnings.append(
                _preflight_finding(
                    finding_id="bind-loopback-http",
                    title="Control plane is bound to loopback HTTP.",
                    detail="Loopback HTTP is acceptable for a local hosted-alpha server.",
                    recommendation="Use HTTPS before exposing this URL beyond the local machine.",
                    overridable=False,
                )
            )
        return [], warnings, safer_command, "", "", safer_command
    policy = _as_dict(load_shared_workspace_manifest(workspace).get("trust_policy", {}))
    require_secure = bool(policy.get("require_secure_control_plane", True))
    allowed_hosts = {str(item).strip().lower() for item in _as_list(policy.get("allowed_control_plane_hosts", [])) if str(item).strip()}
    finding_id = "bind-insecure-control-plane"
    if require_secure or host not in allowed_hosts:
        cause = (
            "Published control-plane URL requires https under the current trust policy."
            if require_secure
            else f"Host '{host}' is not in the allowed control-plane host list."
        )
        return (
            [
                _preflight_finding(
                    finding_id=finding_id,
                    title="Insecure control-plane URL is not allowed.",
                    detail=cause,
                    recommendation=safer_command,
                    overridable=False,
                )
            ],
            [],
            safer_command,
            "Refused to bind an insecure control-plane URL.",
            f"{cause} Finding: {finding_id}.",
            "Bind an https URL, or allow insecure URLs only for an explicit host allowlist.",
        )
    return (
        [],
        [
            _preflight_finding(
                finding_id=finding_id,
                title="Binding an insecure control-plane URL that policy explicitly allows.",
                detail="The host is allowlisted and the trust policy permits insecure URLs.",
                recommendation="Prefer HTTPS before sharing this URL with another machine.",
                overridable=False,
            )
        ],
        safer_command,
        "",
        "",
        safer_command,
    )


def _release_preflight(
    candidate: Dict[str, object],
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]], str, str, str, str]:
    worker_id = str(candidate.get("worker_id", "")).strip() or "<worker-id>"
    safer_command = f"cognisync control-plane release-worker {worker_id} --requeue-active-jobs"
    return [], [], safer_command, "", "", safer_command


def _preflight_decision(
    action: str,
    blocking: List[Dict[str, object]],
    warnings: List[Dict[str, object]],
    safer_command: str,
    allow_hosted_risk: bool,
    problem: str,
    cause: str,
    fix: str,
) -> Dict[str, object]:
    non_overridable = [item for item in blocking if not bool(item.get("overridable", False))]
    overridable = [item for item in blocking if bool(item.get("overridable", False))]
    if non_overridable:
        status = "block"
        override_required = False
        override_field = ""
        shown_blocking = non_overridable + overridable
    elif overridable and allow_hosted_risk:
        status = "overridden"
        override_required = False
        override_field = "allow_hosted_risk"
        shown_blocking = overridable
    elif overridable:
        status = "block"
        override_required = True
        override_field = "allow_hosted_risk"
        shown_blocking = overridable
    elif warnings:
        status = "warn"
        override_required = False
        override_field = ""
        shown_blocking = []
    else:
        status = "allow"
        override_required = False
        override_field = ""
        shown_blocking = []
    if status == "overridden":
        finding_ids = ", ".join(str(item.get("finding_id", "")) for item in shown_blocking)
        message = "\n".join(
            [
                "Problem: The hosted action was allowed with an explicit risk override.",
                f"Cause: Findings would have blocked it: {finding_ids}.",
                f"Fix: Prefer this safer command next time: {safer_command}",
                "Override: --allow-hosted-risk was accepted and recorded.",
            ]
        )
    elif status == "block":
        lines = [f"Problem: {problem}", f"Cause: {cause}", f"Fix: {fix}"]
        if override_required:
            lines.append(
                "Override: rerun with --allow-hosted-risk if you intentionally accept this hosted-alpha risk."
            )
        message = "\n".join(lines)
    elif status == "warn":
        finding_ids = ", ".join(str(item.get("finding_id", "")) for item in warnings)
        message = f"Hosted action allowed with warnings: {finding_ids}."
    else:
        message = "Hosted action allowed."
    return {
        "schema_version": 1,
        "action": action,
        "status": status,
        "blocking_findings": _public_preflight_findings(shown_blocking),
        "warning_findings": _public_preflight_findings(warnings if status != "block" else warnings),
        "override_required": override_required,
        "override_field": override_field,
        "safer_command": safer_command,
        "message": message,
    }


def _role_allowed_scopes(role: str) -> set:
    from cognisync.control_plane import DEFAULT_CONTROL_SCOPES

    normalized = str(role or "").strip().lower()
    return set(DEFAULT_CONTROL_SCOPES.get(normalized, ["control.read"]))


def _preflight_finding(
    finding_id: str,
    title: str,
    detail: str,
    recommendation: str,
    overridable: bool,
) -> Dict[str, object]:
    return {
        "finding_id": finding_id,
        "severity": "high",
        "title": title,
        "detail": detail,
        "recommendation": recommendation,
        "overridable": overridable,
    }


def _public_preflight_findings(findings: List[Dict[str, object]]) -> List[Dict[str, object]]:
    public: List[Dict[str, object]] = []
    for finding in findings:
        item = dict(finding)
        item.pop("overridable", None)
        public.append(item)
    return public


def _sanitize_candidate(candidate: Optional[Dict[str, object]]) -> Dict[str, object]:
    secret_keys = {"token", "token_hash", "raw_token", "authorization", "bearer", "password"}
    safe: Dict[str, object] = {}
    for key, value in dict(candidate or {}).items():
        if str(key).strip().lower() in secret_keys:
            continue
        if isinstance(value, str) and value.startswith("cp_"):
            continue
        safe[str(key)] = value
    return safe


def _is_loopback_host(host: str) -> bool:
    return host.strip().lower() in {"localhost", "127.0.0.1", "::1"}


def _token_findings(workspace: Workspace, tokens: List[object]) -> List[Dict[str, object]]:
    findings: List[Dict[str, object]] = []
    for raw_token in tokens:
        token = _as_dict(raw_token)
        if str(token.get("status", "")) != "active":
            continue
        principal_id = str(token.get("principal_id", "")).strip() or "unknown"
        role = str(token.get("role", "")).strip().lower()
        scopes = {str(scope) for scope in _as_list(token.get("scopes", []))}
        expires_at = str(token.get("expires_at", "")).strip()
        token_id = str(token.get("token_id", "")).strip()

        if not expires_at:
            findings.append(
                _finding(
                    finding_id=f"token-no-expiry:{principal_id}",
                    severity="medium",
                    title="Active control-plane token has no expiry.",
                    detail=(
                        "Long-lived bearer tokens increase the blast radius if copied into shell history, "
                        "bundles, or logs."
                    ),
                    recommendation="Re-issue the token with `--expires-in-hours` and revoke the long-lived token.",
                    path=workspace.relative_path(workspace.control_plane_manifest_path),
                    related_ids=[token_id] if token_id else [],
                )
            )
            if role == "operator" and scopes & BROAD_OPERATOR_SCOPES:
                findings.append(
                    _finding(
                        finding_id=f"token-operator-no-expiry:{principal_id}",
                        severity="high",
                        title="Operator token has broad hosted scopes and no expiry.",
                        detail=(
                            "Operator tokens can mutate hosted-alpha state and should be time-bounded "
                            "before remote use."
                        ),
                        recommendation=(
                            "Re-issue the token with `--expires-in-hours` and only the scopes needed by "
                            "that worker or operator."
                        ),
                        path=workspace.relative_path(workspace.control_plane_manifest_path),
                        related_ids=[token_id] if token_id else [],
                    )
                )
        elif _timestamp_is_past(expires_at):
            findings.append(
                _finding(
                    finding_id=f"token-expired-active:{principal_id}",
                    severity="high",
                    title="Active control-plane token is past its expiry.",
                    detail=(
                        "The token should be marked expired on validation, but it is still recorded as active "
                        "in the manifest."
                    ),
                    recommendation="Validate or revoke the token so hosted status reflects the real access posture.",
                    path=workspace.relative_path(workspace.control_plane_manifest_path),
                    related_ids=[token_id] if token_id else [],
                )
            )
    return findings


def _trust_policy_findings(workspace: Workspace, sharing_payload: Dict[str, object]) -> List[Dict[str, object]]:
    findings: List[Dict[str, object]] = []
    trust_policy = _as_dict(sharing_payload.get("trust_policy", {}))
    if not bool(trust_policy.get("require_secure_control_plane", True)):
        findings.append(
            _finding(
                finding_id="trust-policy-insecure-control-plane",
                severity="high",
                title="Shared-workspace policy allows insecure control-plane URLs.",
                detail="Remote peers and attached remotes can use non-HTTPS control-plane URLs under this policy.",
                recommendation="Enable `--require-secure-control-plane` before issuing hosted peer bundles.",
                path=workspace.relative_path(workspace.shared_workspace_manifest_path),
            )
        )
    allowed_peer_capabilities = _as_list(trust_policy.get("allowed_peer_capabilities", []))
    if bool(trust_policy.get("allow_remote_workers", True)) and not allowed_peer_capabilities:
        findings.append(
            _finding(
                finding_id="trust-policy-peer-capabilities-any",
                severity="medium",
                title="Remote workers are allowed without a peer capability allowlist.",
                detail="Accepted peers can request any supported peer capability unless the trust policy narrows them.",
                recommendation=(
                    "Set explicit `--allow-peer-capability` values for the hosted-alpha work you intend "
                    "to delegate."
                ),
                path=workspace.relative_path(workspace.shared_workspace_manifest_path),
            )
        )
    if str(trust_policy.get("max_peer_role", "operator")) == "operator":
        findings.append(
            _finding(
                finding_id="trust-policy-max-peer-role-operator",
                severity="medium",
                title="Shared-workspace policy permits operator peers.",
                detail=(
                    "Operator peers can mutate queue, sharing, and control-plane state when granted "
                    "matching scopes."
                ),
                recommendation=(
                    "Lower `--max-peer-role` to `reviewer` unless remote operators are intentionally part "
                    "of this workspace."
                ),
                path=workspace.relative_path(workspace.shared_workspace_manifest_path),
            )
        )
    return findings


def _worker_findings(workspace: Workspace, worker_payload: Dict[str, object]) -> List[Dict[str, object]]:
    findings: List[Dict[str, object]] = []
    for raw_worker in _as_list(worker_payload.get("workers", [])):
        worker = _as_dict(raw_worker)
        status = str(worker.get("status", "")).strip().lower()
        if status not in {"claimed", "running"}:
            continue
        last_seen_at = str(worker.get("last_seen_at", "")).strip()
        if not _timestamp_is_older_than(last_seen_at, STALE_WORKER_THRESHOLD):
            continue
        worker_id = str(worker.get("worker_id", "")).strip() or "unknown"
        findings.append(
            _finding(
                finding_id=f"worker-stale-active:{worker_id}",
                severity="high",
                title="Hosted worker owns active work but has not checked in recently.",
                detail="A stale active worker can leave hosted jobs leased without visible progress.",
                recommendation="Use `control-plane release-worker --requeue-active-jobs` if the worker is gone.",
                path=workspace.relative_path(workspace.worker_registry_path),
                related_ids=[str(worker.get("current_job_id", ""))] if worker.get("current_job_id") else [],
            )
        )
    return findings


def _queue_findings(workspace: Workspace, queue_payload: Dict[str, object]) -> List[Dict[str, object]]:
    findings: List[Dict[str, object]] = []
    queued_count = _safe_int(queue_payload.get("queued_count", 0))
    if queued_count > 0:
        findings.append(
            _finding(
                finding_id="job-queue-backlog",
                severity="info",
                title=f"Hosted queue has {queued_count} queued job(s).",
                detail="Queued hosted work is waiting for a compatible local or remote worker.",
                recommendation=(
                    "Start a worker with matching `--capability` values or intentionally leave the backlog queued."
                ),
                path=workspace.relative_path(workspace.job_queue_manifest_path),
            )
        )
    return findings


def _notification_findings(workspace: Workspace, notification_payload: Dict[str, object]) -> List[Dict[str, object]]:
    findings: List[Dict[str, object]] = []
    for raw_notification in _as_list(notification_payload.get("notifications", [])):
        notification = _as_dict(raw_notification)
        if str(notification.get("severity", "")) != "high":
            continue
        kind = str(notification.get("kind", "notification")).strip() or "notification"
        findings.append(
            _finding(
                finding_id=f"notification-high:{kind}",
                severity="high",
                title=str(notification.get("title", "High-severity hosted notification")),
                detail=str(notification.get("detail", "")),
                recommendation=(
                    "Resolve or intentionally dismiss the underlying workspace condition before exposing "
                    "hosted workflows."
                ),
                path=str(notification.get("path", ""))
                or workspace.relative_path(workspace.notifications_manifest_path),
                related_ids=[
                    str(item)
                    for item in _as_list(notification.get("related_paths", []))
                    if str(item).strip()
                ],
            )
        )
    return findings


def _worker_session_findings(workspace: Workspace) -> List[Dict[str, object]]:
    findings: List[Dict[str, object]] = []
    for session in _worker_sessions(workspace):
        status = str(session.get("status", "")).strip().lower()
        if status == "released":
            continue
        expires_at = str(session.get("expires_at", "")).strip()
        if not expires_at or not _timestamp_is_past(expires_at):
            continue
        worker_id = str(session.get("worker_id", "")).strip() or "unknown"
        findings.append(
            _finding(
                finding_id=f"worker-session-expired:{worker_id}",
                severity="high",
                title="Worker session is still active after its expiry.",
                detail="The session manifest still looks active, but expires_at is in the past.",
                recommendation=_recovery_command(worker_id),
                path=workspace.relative_path(workspace.worker_sessions_manifest_path),
                related_ids=[str(session.get("current_job_id", ""))] if session.get("current_job_id") else [],
            )
        )
    return findings


def _stuck_job_findings(workspace: Workspace) -> List[Dict[str, object]]:
    findings: List[Dict[str, object]] = []
    sessions = {
        str(session.get("worker_id", "")).strip(): session
        for session in _worker_sessions(workspace)
        if str(session.get("worker_id", "")).strip()
    }
    for job in _job_manifests(workspace):
        status = str(job.get("status", "")).strip().lower()
        if status not in {"claimed", "running"}:
            continue
        lease = _as_dict(job.get("lease", {}))
        worker_id = str(lease.get("worker_id", "")).strip() or "unknown"
        session = sessions.get(worker_id)
        session_released = session is not None and str(session.get("status", "")).strip().lower() == "released"
        session_missing = session is None
        session_expired = session is not None and _timestamp_is_past(str(session.get("expires_at", "")).strip())
        lease_expired = _timestamp_is_past(str(lease.get("lease_expires_at", "")).strip())
        session_gone = session_missing or session_released or session_expired
        if session_released:
            pass
        elif lease_expired and session_gone:
            pass
        else:
            continue
        job_id = str(job.get("job_id", "")).strip() or "unknown"
        findings.append(
            _finding(
                finding_id=f"job-stuck-expired-lease:{job_id}",
                severity="high",
                title="Claimed job is stuck on a missing, released, or expired worker.",
                detail="The job is still claimed or running, and its worker session cannot finish it.",
                recommendation=_recovery_command(worker_id),
                path=workspace.relative_path(workspace.job_manifests_dir / f"{job_id}.json"),
                related_ids=[worker_id] if worker_id != "unknown" else [],
            )
        )
    return findings


def _remote_token_findings(workspace: Workspace, sharing_payload: Dict[str, object]) -> List[Dict[str, object]]:
    findings: List[Dict[str, object]] = []
    for raw_remote in _as_list(sharing_payload.get("attached_remotes", [])):
        remote = _as_dict(raw_remote)
        if not str(remote.get("token", "")).strip():
            continue
        remote_id = str(remote.get("remote_id", "")).strip() or "unknown"
        findings.append(
            _finding(
                finding_id=f"remote-plaintext-token:{remote_id}",
                severity="high",
                title="Attached remote stores a bearer token in the shared-workspace manifest.",
                detail=(
                    "Portable sync currently keeps the remote bearer token in .cognisync/shared-workspace.json. "
                    "The token value is not rendered here."
                ),
                recommendation=(
                    "Use a short-lived remote token, restrict permissions on .cognisync/shared-workspace.json, "
                    "and rotate the remote bundle when the relationship changes."
                ),
                path=workspace.relative_path(workspace.shared_workspace_manifest_path),
                related_ids=[remote_id],
            )
        )
    return findings


def _worker_sessions(workspace: Workspace) -> List[Dict[str, object]]:
    payload = _read_json(workspace.worker_sessions_manifest_path)
    return [_as_dict(item) for item in _as_list(payload.get("sessions", []))]


def _job_manifests(workspace: Workspace) -> List[Dict[str, object]]:
    directory = workspace.job_manifests_dir
    if not directory.exists():
        return []
    return [_read_json(path) for path in sorted(directory.glob("*.json"))]


def _recovery_command(worker_id: str) -> str:
    return f"cognisync control-plane release-worker {worker_id} --requeue-active-jobs"


def _finding(
    finding_id: str,
    severity: str,
    title: str,
    detail: str,
    recommendation: str,
    path: str,
    related_ids: Optional[List[str]] = None,
) -> Dict[str, object]:
    return {
        "finding_id": finding_id,
        "severity": severity,
        "title": title,
        "detail": detail,
        "recommendation": recommendation,
        "path": path,
        "related_ids": list(related_ids or []),
    }


def _sorted_findings(findings: List[Dict[str, object]]) -> List[Dict[str, object]]:
    findings.sort(
        key=lambda item: (
            SEVERITY_RANK.get(str(item.get("severity", "info")), 99),
            str(item.get("finding_id", "")),
        )
    )
    return findings


def _timestamp_is_past(value: str) -> bool:
    parsed = _parse_timestamp(value)
    if parsed is None:
        return False
    return parsed <= datetime.now(timezone.utc)


def _timestamp_is_older_than(value: str, threshold: timedelta) -> bool:
    parsed = _parse_timestamp(value)
    if parsed is None:
        return False
    return parsed <= datetime.now(timezone.utc) - threshold


def _parse_timestamp(value: str) -> Optional[datetime]:
    normalized = str(value or "").strip()
    if not normalized:
        return None
    if normalized.endswith("Z"):
        normalized = f"{normalized[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _as_list(value: object) -> List[object]:
    if isinstance(value, list):
        return value
    return []


def _as_dict(value: object) -> Dict[str, object]:
    if isinstance(value, dict):
        return value
    return {}


def _safe_int(value: object) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _read_json(path) -> Dict[str, object]:
    if not path.exists():
        return {}
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError:
        return {}
    if not raw.strip():
        return {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {}
