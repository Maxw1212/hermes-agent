"""Regression tests for keeping local commands out of the gateway cgroup."""

from pathlib import Path

import tools.environments.local as local


def test_gateway_system_service_is_routed_through_transient_scope(monkeypatch):
    monkeypatch.setattr(local, "_read_self_cgroup", lambda: "/system.slice/hermes-gateway.service")
    monkeypatch.setattr(local.shutil, "which", lambda name: "/usr/bin/systemd-run" if name == "systemd-run" else None)
    monkeypatch.setattr(local.os.path, "isdir", lambda path: path == "/run/systemd/system")
    monkeypatch.setattr(local.uuid, "uuid4", lambda: type("U", (), {"hex": "abc123"})())

    wrapped = local._isolate_gateway_command(["/bin/bash", "-c", "make test"])

    assert wrapped == [
        "/usr/bin/systemd-run", "--scope", "--quiet", "--collect",
        "--slice=hermes-workers.slice",
        "--unit=hermes-terminal-abc123.scope", "--", "/bin/bash", "-c", "make test",
    ]


def test_gateway_user_service_uses_user_manager(monkeypatch):
    monkeypatch.setattr(
        local,
        "_read_self_cgroup",
        lambda: "/user.slice/user-1000.slice/user@1000.service/app.slice/hermes-gateway.service",
    )
    monkeypatch.setattr(local.shutil, "which", lambda name: "/usr/bin/systemd-run")
    monkeypatch.setattr(local.os.path, "isdir", lambda path: True)

    wrapped = local._isolate_gateway_command(["bash", "-c", "true"])

    assert "--user" in wrapped
    assert wrapped[-3:] == ["bash", "-c", "true"]


def test_non_gateway_process_is_not_wrapped(monkeypatch):
    monkeypatch.setattr(local, "_read_self_cgroup", lambda: "/user.slice/user-1000.slice/session-4.scope")

    command = ["bash", "-c", "true"]
    assert local._isolate_gateway_command(command) is command


def test_missing_systemd_run_falls_back_without_breaking_terminal(monkeypatch):
    monkeypatch.setattr(local, "_read_self_cgroup", lambda: "/system.slice/hermes-gateway.service")
    monkeypatch.setattr(local.shutil, "which", lambda name: None)

    command = ["bash", "-c", "true"]
    assert local._isolate_gateway_command(command) is command


def test_run_bash_tracks_wrapped_process_for_existing_group_cancellation(monkeypatch, tmp_path):
    env = object.__new__(local.LocalEnvironment)
    env.env = {}
    env.cwd = str(tmp_path)
    monkeypatch.setattr(local, "_find_bash", lambda: "/bin/bash")
    monkeypatch.setattr(local, "_make_run_env", lambda _env: {})
    monkeypatch.setattr(
        local,
        "_isolate_gateway_command",
        lambda argv: ["systemd-run", "--scope", "--", *argv],
    )

    captured = {}

    class Proc:
        pid = 4242

    def fake_popen(args, **kwargs):
        captured["args"] = args
        captured["kwargs"] = kwargs
        return Proc()

    monkeypatch.setattr(local.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(local.os, "getpgid", lambda pid: pid)

    proc = env._run_bash("sleep 60")

    assert proc.pid == 4242
    assert proc._hermes_pgid == 4242
    assert captured["args"][-3:] == ["/bin/bash", "-c", "sleep 60"]
    assert captured["kwargs"]["start_new_session"] is True
