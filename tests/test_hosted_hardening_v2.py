import io
import json
import tempfile
import threading
import unittest
from contextlib import redirect_stderr
from http.client import HTTPConnection
from pathlib import Path
from unittest.mock import patch

from tests import support  # noqa: F401

import cognisync.sharing as sharing_module
from cognisync.cli import main
from cognisync.control_plane import create_control_plane_server
from cognisync.hosted_hardening import build_hosted_action_preflight, build_hosted_hardening_report
from cognisync.sharing import attach_remote_payload
from cognisync.workspace import Workspace


class HostedHardeningV2Tests(unittest.TestCase):
    def test_role_scope_mismatch_is_rejected_without_an_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            self.assertEqual(main(["init", str(root), "--name", "Role Scope Workspace"]), 0)
            self.assertEqual(main(["access", "grant", "viewer-1", "viewer", "--workspace", str(root)]), 0)

            stderr = io.StringIO()
            with redirect_stderr(stderr):
                exit_code = main(
                    [
                        "control-plane",
                        "issue-token",
                        "viewer-1",
                        "--workspace",
                        str(root),
                        "--scope",
                        "control.admin",
                        "--expires-in-hours",
                        "12",
                    ]
                )

            error = stderr.getvalue()
            self.assertEqual(exit_code, 2)
            self.assertIn("Problem:", error)
            self.assertIn("Cause:", error)
            self.assertIn("Fix:", error)
            self.assertIn("token-role-scope-mismatch:viewer-1", error)
            self.assertNotIn("Override:", error)
            self.assertNotIn("token_hash", error)
            control = json.loads((root / ".cognisync" / "control-plane.json").read_text(encoding="utf-8"))
            self.assertEqual(control["tokens"], [])

    def test_broad_operator_token_requires_expiry_or_explicit_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            self.assertEqual(main(["init", str(root), "--name", "Broad Token Workspace"]), 0)

            stderr = io.StringIO()
            with redirect_stderr(stderr):
                blocked = main(
                    [
                        "control-plane",
                        "issue-token",
                        "local-operator",
                        "--workspace",
                        str(root),
                    ]
                )
            error = stderr.getvalue()
            self.assertEqual(blocked, 2)
            self.assertIn("Problem:", error)
            self.assertIn("Cause:", error)
            self.assertIn("Fix:", error)
            self.assertIn("Override:", error)
            self.assertIn("--allow-hosted-risk", error)
            self.assertIn("token-operator-no-expiry:local-operator", error)
            self.assertIn("--expires-in-hours 12", error)
            self.assertNotIn("token_hash", error)

            self.assertEqual(
                main(
                    [
                        "control-plane",
                        "issue-token",
                        "local-operator",
                        "--workspace",
                        str(root),
                        "--expires-in-hours",
                        "12",
                        "--output-file",
                        str(Path(tmp) / "safe-token.json"),
                    ]
                ),
                0,
            )
            safe_payload = json.loads((root / ".cognisync" / "control-plane.json").read_text(encoding="utf-8"))
            self.assertTrue(safe_payload["tokens"][0]["expires_at"])

            stderr = io.StringIO()
            with redirect_stderr(stderr):
                overridden = main(
                    [
                        "control-plane",
                        "issue-token",
                        "local-operator",
                        "--workspace",
                        str(root),
                        "--allow-hosted-risk",
                    ]
                )
            notice = stderr.getvalue()
            self.assertEqual(overridden, 0)
            self.assertIn("Recorded hosted-risk override", notice)
            self.assertNotIn("token_hash", notice)
            manifest = json.loads((root / ".cognisync" / "control-plane.json").read_text(encoding="utf-8"))
            self.assertTrue(manifest["risk_events"])
            self.assertEqual(manifest["risk_events"][-1]["action"], "issue_token")
            self.assertNotIn("cp_", json.dumps(manifest["risk_events"]))
            for token in manifest["tokens"]:
                self.assertNotIn("token", token)
                self.assertEqual(len(str(token["token_prefix"])), 10)

    def test_http_token_issue_blocks_and_overrides_without_leaking_token_material(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            workspace = Workspace(root)
            workspace.initialize(name="HTTP Token Guard Workspace")
            admin_path = Path(tmp) / "admin-token.json"
            self.assertEqual(
                main(
                    [
                        "control-plane",
                        "issue-token",
                        "local-operator",
                        "--workspace",
                        str(root),
                        "--expires-in-hours",
                        "12",
                        "--output-file",
                        str(admin_path),
                    ]
                ),
                0,
            )
            admin_token = json.loads(admin_path.read_text(encoding="utf-8"))["token"]
            server = create_control_plane_server(workspace=workspace, host="127.0.0.1", port=0)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                blocked_status, blocked_raw, blocked = self._post(
                    server,
                    "/api/tokens/issue",
                    admin_token,
                    {"principal_id": "local-operator"},
                )
                self.assertEqual(blocked_status, 400)
                self.assertEqual(blocked["preflight"]["status"], "block")
                self.assertTrue(blocked["preflight"]["override_required"])
                self.assertEqual(blocked["preflight"]["override_field"], "allow_hosted_risk")
                self.assertIn("safer_command", blocked["preflight"])
                self.assertIn("Problem:", blocked["error"])
                self.assertNotIn("token", blocked)
                self.assertNotIn("token_hash", blocked_raw)
                self.assertNotIn("cp_", blocked_raw)

                allowed_status, allowed_raw, allowed = self._post(
                    server,
                    "/api/tokens/issue",
                    admin_token,
                    {"principal_id": "local-operator", "allow_hosted_risk": True},
                )
                self.assertEqual(allowed_status, 200)
                self.assertTrue(allowed["token"].startswith("cp_"))
                self.assertEqual(allowed["preflight"]["status"], "overridden")
                self.assertNotIn("token_hash", allowed_raw)
                self.assertNotIn(allowed["token"], json.dumps(allowed["preflight"]))
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)

    def test_http_admin_mutations_reject_operator_token_with_only_control_read(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            workspace = Workspace(root)
            workspace.initialize(name="Admin Scope Workspace")
            token_path = Path(tmp) / "read-token.json"
            self.assertEqual(
                main(
                    [
                        "control-plane",
                        "issue-token",
                        "local-operator",
                        "--workspace",
                        str(root),
                        "--scope",
                        "control.read",
                        "--expires-in-hours",
                        "12",
                        "--output-file",
                        str(token_path),
                    ]
                ),
                0,
            )
            token_value = json.loads(token_path.read_text(encoding="utf-8"))["token"]
            server = create_control_plane_server(workspace=workspace, host="127.0.0.1", port=0)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                for path, body in (
                    ("/api/share/set-policy", {"max_peer_role": "reviewer"}),
                    ("/api/share/issue-peer-bundle", {"peer_ref": "remote-ops", "expires_in_hours": 12}),
                    ("/api/workers/release", {"worker_id": "remote-a"}),
                ):
                    status, raw, payload = self._post(server, path, token_value, body)
                    self.assertEqual(status, 403, path)
                    self.assertIn("control.admin", payload["error"])
                    self.assertNotIn("token_hash", raw)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)

    def test_peer_bundle_expiry_propagates_and_broad_bundle_without_expiry_is_blocked(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            bundle_path = Path(tmp) / "remote-ops.json"
            self._accept_remote_operator(root)

            stderr = io.StringIO()
            with redirect_stderr(stderr):
                blocked = main(
                    [
                        "share",
                        "issue-peer-bundle",
                        "remote-ops",
                        "--workspace",
                        str(root),
                        "--output-file",
                        str(bundle_path),
                    ]
                )
            self.assertEqual(blocked, 2)
            self.assertIn("peer-bundle-no-expiry:remote-ops", stderr.getvalue())
            self.assertIn("Problem:", stderr.getvalue())
            self.assertFalse(bundle_path.exists())

            self.assertEqual(
                main(
                    [
                        "share",
                        "issue-peer-bundle",
                        "remote-ops",
                        "--workspace",
                        str(root),
                        "--expires-in-hours",
                        "12",
                        "--output-file",
                        str(bundle_path),
                    ]
                ),
                0,
            )
            bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
            self.assertTrue(bundle["expires_at"])
            self.assertNotIn("token_hash", json.dumps(bundle))
            sharing = json.loads((root / ".cognisync" / "shared-workspace.json").read_text(encoding="utf-8"))
            peer = next(item for item in sharing["peers"] if item["peer_id"] == "remote-ops")
            self.assertEqual(peer["last_bundle_expires_at"], bundle["expires_at"])
            control = json.loads((root / ".cognisync" / "control-plane.json").read_text(encoding="utf-8"))
            self.assertEqual(control["tokens"][0]["expires_at"], bundle["expires_at"])

    def test_peer_bundle_write_failure_revokes_the_issued_token(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            self._accept_remote_operator(root)
            real_write = sharing_module._write_shared_workspace_manifest
            calls = {"count": 0}

            def fail_second_write(workspace, payload):
                calls["count"] += 1
                if calls["count"] >= 2:
                    raise OSError("disk full")
                return real_write(workspace, payload)

            with patch("cognisync.sharing._write_shared_workspace_manifest", side_effect=fail_second_write):
                with self.assertRaises(OSError):
                    sharing_module.issue_shared_peer_bundle(
                        Workspace(root),
                        peer_ref="remote-ops",
                        expires_in_hours=12,
                    )

            control = json.loads((root / ".cognisync" / "control-plane.json").read_text(encoding="utf-8"))
            self.assertEqual(control["tokens"][0]["status"], "revoked")
            self.assertNotIn("token", control["tokens"][0])
            self.assertEqual(len(str(control["tokens"][0]["token_prefix"])), 10)

    def test_insecure_trust_policy_requires_allowlist_and_explicit_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            self.assertEqual(main(["init", str(root), "--name", "Trust Policy Guard Workspace"]), 0)

            stderr = io.StringIO()
            with redirect_stderr(stderr):
                open_hosts = main(
                    [
                        "share",
                        "set-policy",
                        "--workspace",
                        str(root),
                        "--allow-insecure-control-plane",
                        "--allow-hosted-risk",
                    ]
                )
            self.assertEqual(open_hosts, 2)
            self.assertIn("trust-policy-insecure-open-hosts", stderr.getvalue())
            self.assertIn("Problem:", stderr.getvalue())
            self.assertNotIn("Override:", stderr.getvalue())
            policy = json.loads((root / ".cognisync" / "shared-workspace.json").read_text(encoding="utf-8"))
            self.assertTrue(policy["trust_policy"]["require_secure_control_plane"])

            stderr = io.StringIO()
            with redirect_stderr(stderr):
                allowlisted = main(
                    [
                        "share",
                        "set-policy",
                        "--workspace",
                        str(root),
                        "--allow-insecure-control-plane",
                        "--allow-control-plane-host",
                        "control.example.test",
                    ]
                )
            self.assertEqual(allowlisted, 2)
            self.assertIn("trust-policy-insecure-control-plane", stderr.getvalue())
            self.assertIn("--allow-hosted-risk", stderr.getvalue())

            self.assertEqual(
                main(
                    [
                        "share",
                        "set-policy",
                        "--workspace",
                        str(root),
                        "--allow-insecure-control-plane",
                        "--allow-control-plane-host",
                        "control.example.test",
                        "--allow-hosted-risk",
                    ]
                ),
                0,
            )
            updated = json.loads((root / ".cognisync" / "shared-workspace.json").read_text(encoding="utf-8"))
            self.assertFalse(updated["trust_policy"]["require_secure_control_plane"])
            control = json.loads((root / ".cognisync" / "control-plane.json").read_text(encoding="utf-8"))
            self.assertEqual(control["risk_events"][-1]["action"], "set_trust_policy")

            stderr = io.StringIO()
            with redirect_stderr(stderr):
                insecure_bind = main(
                    [
                        "share",
                        "bind-control-plane",
                        "http://other.example.test/api",
                        "--workspace",
                        str(root),
                    ]
                )
            self.assertEqual(insecure_bind, 2)
            self.assertIn("allowed control-plane host list", stderr.getvalue())

    def test_loopback_http_control_plane_can_bind_without_a_risk_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            self.assertEqual(main(["init", str(root), "--name", "Loopback Workspace"]), 0)
            self.assertEqual(
                main(
                    [
                        "share",
                        "bind-control-plane",
                        "http://127.0.0.1:8766/api",
                        "--workspace",
                        str(root),
                    ]
                ),
                0,
            )

    def test_recovery_findings_read_sessions_and_job_manifests_directly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            workspace = Workspace(root)
            workspace.initialize(name="Recovery Workspace")
            sessions_path = workspace.worker_sessions_manifest_path
            sessions_path.parent.mkdir(parents=True, exist_ok=True)
            sessions_path.write_text(
                json.dumps(
                    {
                        "sessions": [
                            {
                                "worker_id": "stale-remote",
                                "status": "running",
                                "expires_at": "2000-01-01T00:00:00+00:00",
                                "current_job_id": "job-stuck",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            job_path = workspace.job_manifests_dir / "job-stuck.json"
            job_path.parent.mkdir(parents=True, exist_ok=True)
            job_path.write_text(
                json.dumps(
                    {
                        "job_id": "job-stuck",
                        "status": "claimed",
                        "lease": {
                            "worker_id": "stale-remote",
                            "lease_expires_at": "2000-01-01T00:00:00+00:00",
                        },
                    }
                ),
                encoding="utf-8",
            )

            report = build_hosted_hardening_report(workspace)
            findings = {item["finding_id"]: item for item in report["findings"]}
            self.assertIn("worker-session-expired:stale-remote", findings)
            self.assertIn("job-stuck-expired-lease:job-stuck", findings)
            self.assertIn(
                "cognisync control-plane release-worker stale-remote --requeue-active-jobs",
                findings["job-stuck-expired-lease:job-stuck"]["recommendation"],
            )

    def test_released_worker_with_claimed_job_is_reported(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            workspace = Workspace(root)
            workspace.initialize(name="Released Worker Workspace")
            workspace.worker_sessions_manifest_path.parent.mkdir(parents=True, exist_ok=True)
            workspace.worker_sessions_manifest_path.write_text(
                json.dumps(
                    {
                        "sessions": [
                            {
                                "worker_id": "released-remote",
                                "status": "released",
                                "expires_at": "2999-01-01T00:00:00+00:00",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            job_path = workspace.job_manifests_dir / "job-orphaned.json"
            job_path.parent.mkdir(parents=True, exist_ok=True)
            job_path.write_text(
                json.dumps(
                    {
                        "job_id": "job-orphaned",
                        "status": "claimed",
                        "lease": {
                            "worker_id": "released-remote",
                            "lease_expires_at": "2999-01-01T00:00:00+00:00",
                        },
                    }
                ),
                encoding="utf-8",
            )

            report = build_hosted_hardening_report(workspace)
            finding = next(item for item in report["findings"] if item["finding_id"] == "job-stuck-expired-lease:job-orphaned")
            self.assertIn(
                "cognisync control-plane release-worker released-remote --requeue-active-jobs",
                finding["recommendation"],
            )

    def test_plaintext_remote_token_is_reported_without_rendering_the_token(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "workspace"
            workspace = Workspace(root)
            workspace.initialize(name="Plaintext Remote Workspace")
            secret = "cp_plaintext_secret_token_value"
            attach_remote_payload(
                workspace,
                bundle={
                    "workspace_id": "remote-ws",
                    "workspace_name": "Remote",
                    "principal_id": "remote-ops",
                    "display_name": "Remote Ops",
                    "role": "operator",
                    "server_url": "https://control.example.test/api",
                    "token": secret,
                    "token_id": "token-remote",
                    "scopes": ["control.read"],
                    "capabilities": ["jobs.remote"],
                },
            )

            report = build_hosted_hardening_report(workspace)
            rendered = json.dumps(report)
            self.assertIn("remote-plaintext-token:remote-ws:remote-ops", rendered)
            self.assertNotIn(secret, rendered)
            self.assertNotIn("token_hash", rendered)

            preflight = build_hosted_action_preflight(
                workspace,
                "issue_token",
                {
                    "principal_id": "local-operator",
                    "role": "operator",
                    "scopes": ["control.admin"],
                    "token": secret,
                    "token_hash": "should-not-render",
                },
            )
            preflight_text = json.dumps(preflight)
            self.assertEqual(preflight["status"], "block")
            self.assertNotIn(secret, preflight_text)
            self.assertNotIn("should-not-render", preflight_text)
            self.assertNotIn("token_hash", preflight_text)

    def _accept_remote_operator(self, root: Path) -> None:
        self.assertEqual(main(["init", str(root), "--name", "Peer Bundle Workspace"]), 0)
        self.assertEqual(
            main(
                [
                    "share",
                    "bind-control-plane",
                    "https://control.example.test/api",
                    "--workspace",
                    str(root),
                ]
            ),
            0,
        )
        self.assertEqual(
            main(
                [
                    "share",
                    "invite-peer",
                    "remote-ops",
                    "operator",
                    "--workspace",
                    str(root),
                    "--capability",
                    "jobs.remote",
                ]
            ),
            0,
        )
        self.assertEqual(main(["share", "accept-peer", "remote-ops", "--workspace", str(root)]), 0)

    def _post(self, server, path: str, token: str, body: dict) -> tuple[int, str, dict]:
        host, port = server.server_address
        connection = HTTPConnection(host, port, timeout=5)
        connection.request(
            "POST",
            path,
            body=json.dumps(body),
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
        )
        response = connection.getresponse()
        raw = response.read().decode("utf-8")
        connection.close()
        return response.status, raw, json.loads(raw)
