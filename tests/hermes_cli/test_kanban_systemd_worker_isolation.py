"""Focused tests for dispatcher-spawned systemd worker isolation."""

from __future__ import annotations

from types import SimpleNamespace

from hermes_cli import kanban_db as kb


def _task(**overrides):
    values = {
        "id": "t_isolation",
        "title": "isolation probe",
        "body": None,
        "assignee": "infra-ops",
        "status": "running",
        "priority": 0,
        "created_by": "test",
        "created_at": 1,
        "started_at": 1,
        "completed_at": None,
        "workspace_kind": "scratch",
        "workspace_path": None,
        "claim_lock": "test-host:test-worker",
        "claim_expires": 999999,
        "tenant": None,
        "current_run_id": 42,
    }
    values.update(overrides)
    return kb.Task(**values)


def test_systemd_worker_config_is_explicit_and_bounded():
    task = _task(max_runtime_seconds=321)

    assert kb._systemd_worker_config(
        task, kanban_cfg={"worker_isolation": "process"}
    ) is None
    cfg = kb._systemd_worker_config(
        task,
        kanban_cfg={
            "worker_isolation": "systemd",
            "worker_slice": "hermes-workers.slice",
            "worker_memory_high": "700M",
            "worker_memory_max": "900M",
            "worker_memory_swap_max": "128M",
            "worker_tasks_max": 77,
            "worker_runtime_max_seconds": 999,
        },
    )

    assert cfg == {
        "slice": "hermes-workers.slice",
        "memory_high": "700M",
        "memory_max": "900M",
        "memory_swap_max": "128M",
        "tasks_max": 77,
        "runtime_max_seconds": 321,
    }


def test_auto_isolation_selects_systemd_when_available(monkeypatch):
    monkeypatch.setattr(kb, "_systemd_worker_available", lambda: True)
    assert kb._systemd_worker_config(
        _task(), kanban_cfg={"worker_isolation": "auto"}
    ) is not None


def test_auto_isolation_falls_back_when_systemd_unavailable(monkeypatch):
    monkeypatch.setattr(kb, "_systemd_worker_available", lambda: False)
    assert kb._systemd_worker_config(
        _task(), kanban_cfg={"worker_isolation": "auto"}
    ) is None


def test_unknown_isolation_mode_is_rejected():
    import pytest

    with pytest.raises(ValueError, match="worker_isolation"):
        kb._systemd_worker_config(
            _task(), kanban_cfg={"worker_isolation": "typo"}
        )


def test_spawn_systemd_worker_uses_transient_service_and_returns_main_pid(
    tmp_path, monkeypatch
):
    task = _task()
    log_path = tmp_path / "worker.log"
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    monkeypatch.setattr(kb, "get_current_board", lambda: "default")
    monkeypatch.setattr(kb.shutil, "which", lambda name: f"/usr/bin/{name}")
    calls = []

    def fake_run(argv, **kwargs):
        calls.append((argv, kwargs))
        if argv[0].endswith("systemctl"):
            return SimpleNamespace(returncode=0, stdout="4242\n", stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    class FakeLaunch:
        returncode = 0

        def communicate(self):
            return "", ""

    def fake_popen(argv, **kwargs):
        calls.append((argv, kwargs))
        return FakeLaunch()

    monkeypatch.setattr(kb.subprocess, "run", fake_run)
    monkeypatch.setattr(kb.subprocess, "Popen", fake_popen)
    isolation = {
        "slice": "hermes-workers.slice",
        "memory_high": "1100M",
        "memory_max": "1500M",
        "memory_swap_max": "512M",
        "tasks_max": 192,
        "runtime_max_seconds": 14400,
    }

    pid = kb._spawn_systemd_worker(
        task,
        ["/usr/local/bin/hermes", "chat", "-q", "work kanban task t_isolation"],
        {"PATH": "/usr/bin", "API_TOKEN": "not-in-argv"},
        str(workspace),
        log_path,
        isolation,
    )

    assert pid == 4242
    launch_argv, launch_kwargs = calls[0]
    joined = "\n".join(launch_argv)
    assert "--service-type=exec" in launch_argv
    assert "--slice=hermes-workers.slice" in launch_argv
    assert "--property=MemoryHigh=1100M" in launch_argv
    assert "--property=MemoryMax=1500M" in launch_argv
    assert "--property=MemorySwapMax=512M" in launch_argv
    assert "--property=TasksMax=192" in launch_argv
    assert "--property=RuntimeMaxSec=14400" in launch_argv
    assert f"--property=StandardOutput=append:{log_path}" in launch_argv
    assert "ExecStopPost=" in joined
    assert "--setenv=API_TOKEN" in launch_argv
    assert "not-in-argv" not in joined
    assert launch_kwargs["env"]["API_TOKEN"] == "not-in-argv"
    assert calls[1][0][-3:] == ["--property=MainPID", "--value", "--no-pager"]


def test_durable_systemd_exit_status_preserves_reap_classification(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    monkeypatch.setattr(kb, "get_current_board", lambda: "default")
    monkeypatch.setattr(kb.shutil, "which", lambda _name: None)
    cases = [
        ("success exited 0\n", ("clean_exit", 0)),
        ("exit-code exited 75\n", ("rate_limited", 75)),
        ("exit-code exited 9\n", ("nonzero_exit", 9)),
        ("signal killed TERM\n", ("signaled", 15)),
    ]

    for raw, expected in cases:
        _unit, status_path = kb._systemd_worker_identity("t_isolation", 42)
        status_path.parent.mkdir(parents=True, exist_ok=True)
        status_path.write_text(raw, encoding="utf-8")
        assert kb._classify_worker_exit(
            99999, task_id="t_isolation", run_id=42
        ) == expected
        assert not status_path.exists()


def test_default_spawn_routes_to_systemd_without_opening_parent_log(
    tmp_path, monkeypatch
):
    task = _task()
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    monkeypatch.setattr(kb, "_resolve_hermes_argv", lambda: ["/usr/bin/hermes"])
    monkeypatch.setattr(kb, "_resolve_worker_cli_toolsets", lambda _home: None)
    monkeypatch.setattr(
        kb, "_systemd_worker_config", lambda _task: {"slice": "workers"}
    )
    seen = {}

    def fake_spawn(task_arg, cmd, env, cwd, log_path, isolation, *, board=None):
        seen.update(
            task=task_arg,
            cmd=cmd,
            env=env,
            cwd=cwd,
            log_path=log_path,
            isolation=isolation,
            board=board,
        )
        return 1234

    monkeypatch.setattr(kb, "_spawn_systemd_worker", fake_spawn)
    monkeypatch.setattr("hermes_cli.profiles.resolve_profile_env", lambda _p: str(tmp_path))

    assert kb._default_spawn(task, str(workspace), board="default") == 1234
    assert seen["task"] is task
    assert seen["cwd"] == str(workspace)
    assert seen["isolation"] == {"slice": "workers"}
    assert seen["cmd"][-3:] == ["chat", "-q", "work kanban task t_isolation"]
    assert seen["env"]["HERMES_KANBAN_TASK"] == "t_isolation"
    assert seen["log_path"].name == "t_isolation.log"
