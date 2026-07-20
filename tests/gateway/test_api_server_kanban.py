"""Authenticated Hermes Kanban service routes used by Hermes Chat."""

from __future__ import annotations

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
import pytest

from gateway.config import PlatformConfig
from gateway.platforms.api_server import APIServerAdapter
from hermes_cli import kanban_db


_API_KEY = "test-hermes-kanban-api-key"


def _adapter() -> APIServerAdapter:
    return APIServerAdapter(PlatformConfig(enabled=True, extra={"key": _API_KEY}))


def _app(adapter: APIServerAdapter) -> web.Application:
    app = web.Application()
    for method, path, handler in adapter._http_route_table():
        if path.startswith("/api/kanban"):
            app.router.add_route(method, path, handler)
    return app


def _headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {_API_KEY}"}


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    home = tmp_path / "hermes"
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_BOARD", "default")
    kanban_db.init_db(board="default")
    return home


@pytest.mark.asyncio
async def test_kanban_routes_require_api_key(kanban_home):
    adapter = _adapter()
    async with TestClient(TestServer(_app(adapter))) as client:
        response = await client.get("/api/kanban/board")
    assert response.status == 401


@pytest.mark.asyncio
async def test_create_get_comment_and_bounded_log_contract(kanban_home):
    adapter = _adapter()
    async with TestClient(TestServer(_app(adapter))) as client:
        created = await client.post(
            "/api/kanban/tasks",
            headers=_headers(),
            json={
                "title": "Hermes Chat bridge",
                "body": "bounded instructions",
                "assignee": "default",
                "priority": 1,
                "createdBy": "Hermes Chat",
                "board": "default",
                "tenant": "hermes-chat",
                "initialStatus": "running",
                "idempotencyKey": "hermes-chat:test:1",
                "completionContract": "review",
            },
        )
        assert created.status == 201
        payload = await created.json()
        task_id = payload["task"]["id"]
        assert payload["task"] == {
            "id": task_id,
            "title": "Hermes Chat bridge",
            "status": "ready",
            "assignee": "default",
            "priority": 1,
            "created_by": "Hermes Chat",
            "created_at": payload["task"]["created_at"],
            "started_at": None,
            "completed_at": None,
            "tenant": "hermes-chat",
            "board": "default",
            "completionContract": "review",
            "completionOutcome": None,
            "reasoningEffort": None,
            "reasoningSource": "profile/default",
            "reviewOwnership": {
                "effectiveState": None,
                "nextActionOwner": None,
                "actionRequired": "",
                "safeReason": "",
                "continuationTaskId": None,
                "continuationStatus": None,
                "maxNotificationStatus": "not_required",
            },
        }
        assert "workspace_path" not in payload["task"]
        assert "body" not in payload["task"]

        comment = await client.post(
            f"/api/kanban/tasks/{task_id}/comments",
            headers=_headers(),
            json={"board": "default", "body": "Starting", "author": "Hermes Chat"},
        )
        assert comment.status == 201

        detail = await client.get(
            f"/api/kanban/tasks/{task_id}?board=default",
            headers=_headers(),
        )
        assert detail.status == 200
        detail_payload = await detail.json()
        assert detail_payload["task"]["id"] == task_id
        assert detail_payload["comments"][0]["body"] == "Starting"
        assert len(detail_payload["events"]) >= 1
        assert detail_payload["limits"] == {"comments": 100, "events": 200, "runs": 100}

        log_path = kanban_db.worker_log_path(task_id, board="default")
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text("0123456789", encoding="utf-8")
        log = await client.get(
            f"/api/kanban/tasks/{task_id}/log?board=default&tailBytes=4",
            headers=_headers(),
        )
        assert log.status == 200
        assert await log.json() == {
            "ok": True,
            "task_id": task_id,
            "available": True,
            "log": "6789",
            "size_bytes": 10,
            "truncated": True,
        }


@pytest.mark.asyncio
async def test_reasoning_effort_api_create_edit_list_and_validation(kanban_home):
    adapter = _adapter()
    async with TestClient(TestServer(_app(adapter))) as client:
        created = await client.post(
            "/api/kanban/tasks",
            headers=_headers(),
            json={
                "title": "Deep review",
                "assignee": "default",
                "board": "default",
                "reasoningEffort": "ultra",
            },
        )
        assert created.status == 201
        task = (await created.json())["task"]
        assert task["reasoningEffort"] == "ultra"
        assert task["reasoningSource"] == "task"

        edited = await client.patch(
            f"/api/kanban/tasks/{task['id']}",
            headers=_headers(),
            json={"board": "default", "reasoningEffort": "max"},
        )
        assert edited.status == 200
        assert (await edited.json())["task"]["reasoningEffort"] == "max"

        board = await client.get("/api/kanban/board?board=default", headers=_headers())
        assert board.status == 200
        listed = (await board.json())["tasks"][0]
        assert listed["reasoningEffort"] == "max"

        cleared = await client.patch(
            f"/api/kanban/tasks/{task['id']}",
            headers=_headers(),
            json={"board": "default", "reasoningEffort": "inherit"},
        )
        assert cleared.status == 200
        cleared_task = (await cleared.json())["task"]
        assert cleared_task["reasoningEffort"] is None
        assert cleared_task["reasoningSource"] == "profile/default"

        invalid = await client.patch(
            f"/api/kanban/tasks/{task['id']}",
            headers=_headers(),
            json={"board": "default", "reasoningEffort": "extreme"},
        )
        assert invalid.status == 400


@pytest.mark.asyncio
async def test_board_and_runs_are_bounded(kanban_home):
    conn = kanban_db.connect(board="default")
    try:
        for index in range(3):
            kanban_db.create_task(conn, title=f"Task {index}", created_by="test", board="default")
    finally:
        conn.close()

    adapter = _adapter()
    async with TestClient(TestServer(_app(adapter))) as client:
        board = await client.get(
            "/api/kanban/board?board=default&limit=2",
            headers=_headers(),
        )
        assert board.status == 200
        board_payload = await board.json()
        assert len(board_payload["tasks"]) == 2
        assert board_payload["pagination"] == {"limit": 2, "offset": 0, "has_more": True}

        runs = await client.get(
            "/api/kanban/runs?board=default&limit=2",
            headers=_headers(),
        )
        assert runs.status == 200
        assert (await runs.json())["runs"] == []


@pytest.mark.asyncio
async def test_board_and_detail_expose_bounded_user_review_ownership(kanban_home):
    conn = kanban_db.connect(board="default")
    try:
        task_id = kanban_db.create_task(
            conn, title="Approve release", assignee="worker", board="default"
        )
        kanban_db.block_task(
            conn,
            task_id,
            reason=(
                "Need production approval; token=" + "sk-" + "example-secret at "
                "/root/private/release.log"
            ),
            kind="needs_input",
        )
        kanban_db.terminal_control_tick(conn)
    finally:
        conn.close()

    adapter = _adapter()
    async with TestClient(TestServer(_app(adapter))) as client:
        board = await client.get(
            "/api/kanban/board?board=default", headers=_headers()
        )
        detail = await client.get(
            f"/api/kanban/tasks/{task_id}?board=default", headers=_headers()
        )
        board_review = (await board.json())["tasks"][0]["reviewOwnership"]
        detail_review = (await detail.json())["task"]["reviewOwnership"]

    assert board_review == detail_review
    assert board_review["effectiveState"] == "blocked_protected_approval"
    assert board_review["nextActionOwner"] == "max"
    assert board_review["maxNotificationStatus"] == "pending"
    assert "example-secret" not in board_review["safeReason"]
    assert "/root/private" not in board_review["safeReason"]
    assert "[internal path]" in board_review["safeReason"]


@pytest.mark.asyncio
async def test_home_subscription_accepts_board_in_json_body(kanban_home, monkeypatch):
    conn = kanban_db.connect(board="default")
    try:
        task_id = kanban_db.create_task(conn, title="Notify", board="default")
    finally:
        conn.close()

    monkeypatch.setattr(
        "gateway.platforms.api_server._kanban_home_channels",
        lambda: [
            {
                "platform": "telegram",
                "chat_id": "1899553625",
                "thread_id": "839",
                "name": "Kanban audit",
            }
        ],
    )

    adapter = _adapter()
    async with TestClient(TestServer(_app(adapter))) as client:
        subscribed = await client.post(
            f"/api/kanban/tasks/{task_id}/home-subscribe/telegram",
            headers=_headers(),
            json={"board": "default"},
        )
        assert subscribed.status == 200
        assert (await subscribed.json())["home_channels"][0]["subscribed"] is True

        listed = await client.get(
            f"/api/kanban/home-channels?task_id={task_id}&board=default",
            headers=_headers(),
        )
        assert listed.status == 200
        assert (await listed.json())["home_channels"][0]["thread_id"] == "839"

        unsubscribed = await client.delete(
            f"/api/kanban/tasks/{task_id}/home-subscribe/telegram",
            headers=_headers(),
            json={"board": "default"},
        )
        assert unsubscribed.status == 200
        assert (await unsubscribed.json())["home_channels"][0]["subscribed"] is False
