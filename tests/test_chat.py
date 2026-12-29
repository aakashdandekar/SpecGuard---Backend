from __future__ import annotations

import asyncio
import base64
import io
import json
import os
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

# Set required env vars before importing app modules.
os.environ.setdefault("SECRET_KEY", "test-secret-key-for-auth-suite")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/specguard_test")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("COOKIE_SECURE", "false")
os.environ.setdefault("COOKIE_SAMESITE", "lax")
os.environ.setdefault("GEMMA_API_KEY", "test-gemma-key")

from PIL import Image
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

import main as app_main
from src.chatmodule import schema as chat_schema
from src.chatmodule import service as chat_service
from src.chatmodule.model import ChatMessageModel, ChatModel
from src.utils.auth import ACCESS_COOKIE_NAME, create_access_token
from src.utils.database import get_db
from src.utils.redis import get_redis
from src.utils import tools as tools_module


class _FakeScalarResult:
    def __init__(self, values: list) -> None:
        self._values = values

    def scalar_one(self):
        return self._values[0]

    def scalar_one_or_none(self):
        return self._values[0] if self._values else None

    def scalars(self):
        return self

    def all(self) -> list:
        return list(self._values)


class FakeChatAsyncSession:
    def __init__(
        self,
        chats: dict[uuid.UUID, ChatModel],
        messages: list[ChatMessageModel],
    ) -> None:
        self.chats = chats
        self.messages = messages
        self._pending_add: list = []
        self._pending_delete: list = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    def add(self, obj) -> None:
        self._pending_add.append(obj)

    async def delete(self, obj) -> None:
        self._pending_delete.append(obj)

    async def execute(self, stmt) -> _FakeScalarResult:
        compiled = stmt.compile()
        params = compiled.params
        sql_text = str(stmt)

        if "count(" in sql_text.lower() and "chats" in sql_text.lower():
            user_id = params.get("user_id_1")
            count = sum(1 for c in self.chats.values() if c.user_id == user_id)
            return _FakeScalarResult([count])

        if "FROM chats" in sql_text:
            chat_id = params.get("id_1")
            user_id = params.get("user_id_1")

            if chat_id is not None and user_id is not None:
                match = self.chats.get(chat_id)
                if match is not None and match.user_id == user_id:
                    return _FakeScalarResult([match])
                return _FakeScalarResult([])

            if chat_id is not None:
                match = self.chats.get(chat_id)
                return _FakeScalarResult([match] if match is not None else [])

            if user_id is not None:
                rows = [c for c in self.chats.values() if c.user_id == user_id]
                rows.sort(key=lambda c: c.updated_at, reverse=True)
                limit = params.get("param_1")
                offset = params.get("param_2", 0)
                if isinstance(offset, int) and offset > 0:
                    rows = rows[offset:]
                if isinstance(limit, int):
                    rows = rows[:limit]
                return _FakeScalarResult(rows)

        if "FROM chat_messages" in sql_text:
            chat_id = params.get("chat_id_1")
            rows = [m for m in self.messages if m.chat_id == chat_id]
            if "DESC" in sql_text:
                rows.sort(key=lambda m: m.created_at, reverse=True)
            else:
                rows.sort(key=lambda m: m.created_at)
            limit = params.get("param_1")
            offset = params.get("param_2", 0)
            if isinstance(offset, int) and offset > 0:
                rows = rows[offset:]
            if isinstance(limit, int):
                rows = rows[:limit]
            return _FakeScalarResult(rows)

        return _FakeScalarResult([])

    async def commit(self) -> None:
        base_now = datetime.now(timezone.utc)
        for idx, obj in enumerate(self._pending_add):
            ts = base_now + timedelta(microseconds=idx + len(self.messages) + len(self.chats))
            if obj.id is None:
                obj.id = uuid.uuid4()
            if getattr(obj, "created_at", None) is None:
                obj.created_at = ts
            if isinstance(obj, ChatModel):
                if getattr(obj, "updated_at", None) is None:
                    obj.updated_at = ts
                self.chats[obj.id] = obj
            elif isinstance(obj, ChatMessageModel):
                self.messages.append(obj)
        self._pending_add.clear()

        for obj in self._pending_delete:
            if isinstance(obj, ChatModel):
                self.chats.pop(obj.id, None)
                self.messages[:] = [m for m in self.messages if m.chat_id != obj.id]
        self._pending_delete.clear()

    async def rollback(self) -> None:
        self._pending_add.clear()
        self._pending_delete.clear()

    async def refresh(self, obj) -> None:
        return None


class _FakePubSub:
    def __init__(self, messages: list[dict] | None = None) -> None:
        self.subscribed: list[str] = []
        self._messages = list(messages or [])

    async def subscribe(self, channel: str) -> None:
        self.subscribed.append(channel)

    async def get_message(self, ignore_subscribe_messages: bool = True, timeout: float = 15.0):
        if self._messages:
            return self._messages.pop(0)
        return None

    async def unsubscribe(self, channel: str) -> None:
        return None

    async def aclose(self) -> None:
        return None


class FakeChatRedis:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.lists: dict[str, list[str]] = {}
        self.ttls: dict[str, int] = {}
        self.pubsub_messages: list[dict] = []
        self.published: list[tuple[str, str]] = []

    async def publish(self, channel: str, message: str) -> int:
        self.published.append((channel, message))
        return 1

    async def set(self, key: str, value: str, nx: bool = False, ex: int | None = None) -> bool:
        if nx and key in self.data:
            return False
        self.data[key] = value
        if ex is not None:
            self.ttls[key] = ex
        return True

    async def get(self, key: str) -> str | None:
        return self.data.get(key)

    async def getdel(self, key: str) -> str | None:
        self.ttls.pop(key, None)
        return self.data.pop(key, None)

    async def rpush(self, key: str, value: str) -> int:
        self.lists.setdefault(key, []).append(value)
        return len(self.lists[key])

    async def expire(self, key: str, seconds: int) -> bool:
        self.ttls[key] = seconds
        return True

    def pubsub(self) -> _FakePubSub:
        return _FakePubSub(self.pubsub_messages)

    async def exists(self, *keys: str) -> int:
        return sum(1 for k in keys if k in self.data)

    async def delete(self, *keys: str) -> int:
        deleted = 0
        for key in keys:
            if key in self.data:
                del self.data[key]
                self.ttls.pop(key, None)
                deleted += 1
            if key in self.lists:
                del self.lists[key]
                self.ttls.pop(key, None)
                deleted += 1
        return deleted

    async def ttl(self, key: str) -> int:
        return self.ttls.get(key, -1)

    async def eval(self, script: str, numkeys: int, *args) -> int:
        if "incrby" in script:
            key = args[0]
            cost = int(args[1])
            budget = int(args[2])
            window = int(args[3])
            current = int(self.data.get(key, "0"))
            if current + cost > budget:
                return -1
            next_val = current + cost
            self.data[key] = str(next_val)
            if current == 0 or key not in self.ttls:
                self.ttls[key] = window
            return next_val

        if "decrby" in script:
            key = args[0]
            cost = int(args[1])
            current = int(self.data.get(key, "0"))
            if current <= cost:
                self.data.pop(key, None)
                self.ttls.pop(key, None)
                return 0
            next_val = current - cost
            self.data[key] = str(next_val)
            return next_val

        if "incr" in script:
            key = args[0]
            window = int(args[1])
            val = int(self.data.get(key, "0")) + 1
            self.data[key] = str(val)
            if val == 1 or key not in self.ttls:
                self.ttls[key] = window
            return val

        key, token = args[0], args[1]
        if self.data.get(key) == token:
            del self.data[key]
            self.ttls.pop(key, None)
            return 1
        return 0


class ASGIResponse:
    def __init__(self, status_code: int, headers: list[tuple[bytes, bytes]], body: bytes) -> None:
        self.status_code = status_code
        self.body = body
        self.headers = {k.decode("latin1").lower(): v.decode("latin1") for k, v in headers}

    def json(self):
        return json.loads(self.body.decode("utf-8"))

    def sse_events(self) -> list[tuple[str, dict]]:
        events: list[tuple[str, dict]] = []
        raw = self.body.decode("utf-8").strip()
        if not raw:
            return events
        for block in raw.split("\n\n"):
            event_name = "message"
            data_str = ""
            for line in block.splitlines():
                if line.startswith("event:"):
                    event_name = line[len("event:"):].strip()
                elif line.startswith("data:"):
                    data_str = line[len("data:"):].strip()
            if data_str:
                events.append((event_name, json.loads(data_str)))
        return events


async def asgi_request(
    method: str,
    path: str,
    *,
    json_body: dict | None = None,
    cookies: dict[str, str] | None = None,
) -> ASGIResponse:
    req_headers: list[tuple[bytes, bytes]] = []
    body_bytes = b""
    if json_body is not None:
        body_bytes = json.dumps(json_body).encode("utf-8")
        req_headers.append((b"content-type", b"application/json"))
        req_headers.append((b"content-length", str(len(body_bytes)).encode("latin1")))
    if cookies:
        cookie_str = "; ".join(f"{k}={v}" for k, v in cookies.items())
        req_headers.append((b"cookie", cookie_str.encode("latin1")))

    raw_path, _, query_str = path.partition("?")
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method.upper(),
        "scheme": "http",
        "path": raw_path,
        "raw_path": raw_path.encode("ascii"),
        "query_string": query_str.encode("ascii"),
        "headers": req_headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    sent_body = False
    response_done = asyncio.Event()

    async def receive():
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body_bytes, "more_body": False}
        await response_done.wait()
        return {"type": "http.disconnect"}

    status_code = 500
    resp_headers: list[tuple[bytes, bytes]] = []
    chunks: list[bytes] = []

    async def send(message):
        nonlocal status_code, resp_headers
        if message["type"] == "http.response.start":
            status_code = message["status"]
            resp_headers = message.get("headers", [])
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))
            if not message.get("more_body", False):
                response_done.set()

    await app_main.app(scope, receive, send)
    return ASGIResponse(status_code=status_code, headers=resp_headers, body=b"".join(chunks))


class _FakeChunk:
    def __init__(self, text: str) -> None:
        self.text = text


class _FakeAsyncChat:
    def __init__(
        self,
        chunks: list[str],
        *,
        error: Exception | None = None,
        capture_context: dict | None = None,
    ) -> None:
        self._chunks = chunks
        self._error = error
        self._capture_context = capture_context

    async def send_message_stream(self, message: str):
        if self._capture_context is not None:
            self._capture_context["chat_id"] = tools_module.current_chat_id.get()
            self._capture_context["user_id"] = tools_module.current_user_id.get()
            self._capture_context["chat_session"] = tools_module.current_chat_session.get()
            self._capture_context["chat_history"] = list(tools_module.current_chat_history.get() or [])
            self._capture_context["event_loop"] = tools_module.current_event_loop.get()

        async def _gen():
            for piece in self._chunks:
                yield _FakeChunk(piece)
            if self._error is not None:
                raise self._error

        return _gen()


class ChatModuleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.chats: dict[uuid.UUID, ChatModel] = {}
        self.messages: list[ChatMessageModel] = []
        self.redis = FakeChatRedis()
        self.user_a = str(uuid.uuid4())
        self.user_b = str(uuid.uuid4())
        self.token_a = create_access_token(self.user_a)
        self.token_b = create_access_token(self.user_b)

        async def override_get_db():
            yield FakeChatAsyncSession(self.chats, self.messages)

        async def override_get_redis():
            yield self.redis

        app_main.app.dependency_overrides[get_db] = override_get_db
        app_main.app.dependency_overrides[get_redis] = override_get_redis
        self._session_patch = patch.object(
            chat_service,
            "AsyncSessionLocal",
            side_effect=lambda: FakeChatAsyncSession(self.chats, self.messages),
        )
        self._session_patch.start()

    def tearDown(self) -> None:
        self._session_patch.stop()
        app_main.app.dependency_overrides.clear()

    async def test_chat_crud_validation_and_multiuser_isolation(self) -> None:
        # Hardcoded constants check
        self.assertEqual(chat_service.CHAT_HISTORY_LIMIT, 40)
        self.assertEqual(chat_service.CHAT_RATE_LIMIT_REQUESTS, 20)
        self.assertEqual(chat_service.CHAT_RATE_LIMIT_WINDOW_SECONDS, 60)
        self.assertGreater(chat_service.CHAT_LOCK_TTL_SECONDS, tools_module.QUERY_USER_TIMEOUT_SECONDS)

        # Unauthenticated request rejected
        unauth = await asgi_request("POST", "/chats", json_body={"title": "Test"})
        self.assertEqual(unauth.status_code, 401)

        # Invalid thinking_level -> 422; blank model -> 422
        bad_level = await asgi_request(
            "POST",
            "/chats",
            json_body={"thinking_level": "extreme"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(bad_level.status_code, 422)

        blank_model = await asgi_request(
            "POST",
            "/chats",
            json_body={"model": "   "},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(blank_model.status_code, 422)

        # User A creates two chats (default model + custom model)
        c1 = await asgi_request(
            "POST",
            "/chats",
            json_body={},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(c1.status_code, 201)
        self.assertEqual(c1.json()["title"], "New Chat")
        self.assertEqual(c1.json()["thinking_level"], "medium")
        self.assertEqual(c1.json()["model"], "gemma-4-26b-a4b-it")

        c2 = await asgi_request(
            "POST",
            "/chats",
            json_body={
                "title": "  PR #42 Review ",
                "thinking_level": "high",
                "model": "  gemma-4-31b-it ",
                "repo_url": "https://github.com/acme/specguard.git",
            },
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(c2.status_code, 201)
        self.assertEqual(c2.json()["title"], "PR #42 Review")
        self.assertEqual(c2.json()["thinking_level"], "high")
        self.assertEqual(c2.json()["model"], "gemma-4-31b-it")
        self.assertEqual(c2.json()["repo_url"], "https://github.com/acme/specguard")
        chat_id_a = c2.json()["id"]

        bad_model = await asgi_request(
            "POST",
            "/chats",
            json_body={"model": "unknown-model-99"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(bad_model.status_code, 422)

        bad_repo = await asgi_request(
            "POST",
            "/chats",
            json_body={"repo_url": "https://gitlab.com/acme/app"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(bad_repo.status_code, 422)

        # Invalid UUID -> 404
        bad_uuid = await asgi_request("GET", "/chats/not-a-uuid", cookies={ACCESS_COOKIE_NAME: self.token_a})
        self.assertEqual(bad_uuid.status_code, 404)

        # Blank message content -> 422
        blank_msg = await asgi_request(
            "POST",
            f"/chats/{chat_id_a}/messages",
            json_body={"content": "   "},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(blank_msg.status_code, 422)

        # User B creates one chat
        c_b = await asgi_request(
            "POST",
            "/chats",
            json_body={"title": "User B Chat"},
            cookies={ACCESS_COOKIE_NAME: self.token_b},
        )
        self.assertEqual(c_b.status_code, 201)

        # User A lists only User A's chats (paginated, newest first)
        list_a = await asgi_request(
            "GET",
            "/chats?limit=1&offset=0",
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(list_a.status_code, 200)
        self.assertEqual(list_a.json()["total"], 2)
        self.assertEqual(len(list_a.json()["items"]), 1)
        self.assertEqual(list_a.json()["items"][0]["id"], chat_id_a)

        # User B cannot access, update, message, or delete User A's chat -> 404
        b_get = await asgi_request("GET", f"/chats/{chat_id_a}", cookies={ACCESS_COOKIE_NAME: self.token_b})
        self.assertEqual(b_get.status_code, 404)

        b_patch = await asgi_request(
            "PATCH",
            f"/chats/{chat_id_a}",
            json_body={"title": "Hijacked"},
            cookies={ACCESS_COOKIE_NAME: self.token_b},
        )
        self.assertEqual(b_patch.status_code, 404)

        b_msg = await asgi_request(
            "POST",
            f"/chats/{chat_id_a}/messages",
            json_body={"content": "hello"},
            cookies={ACCESS_COOKIE_NAME: self.token_b},
        )
        self.assertEqual(b_msg.status_code, 404)

        b_del = await asgi_request("DELETE", f"/chats/{chat_id_a}", cookies={ACCESS_COOKIE_NAME: self.token_b})
        self.assertEqual(b_del.status_code, 404)

        # User A updates chat; empty PATCH -> 422
        empty_patch = await asgi_request(
            "PATCH",
            f"/chats/{chat_id_a}",
            json_body={},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(empty_patch.status_code, 422)

        upd = await asgi_request(
            "PATCH",
            f"/chats/{chat_id_a}",
            json_body={"title": "Updated Review", "thinking_level": "low", "model": "gemma-4-26b-a4b-it"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(upd.status_code, 200)
        self.assertEqual(upd.json()["title"], "Updated Review")
        self.assertEqual(upd.json()["thinking_level"], "low")
        self.assertEqual(upd.json()["model"], "gemma-4-26b-a4b-it")

        # User A deletes chat
        deleted = await asgi_request("DELETE", f"/chats/{chat_id_a}", cookies={ACCESS_COOKIE_NAME: self.token_a})
        self.assertEqual(deleted.status_code, 200)
        self.assertIn("message", deleted.json())
        after_del = await asgi_request("GET", f"/chats/{chat_id_a}", cookies={ACCESS_COOKIE_NAME: self.token_a})
        self.assertEqual(after_del.status_code, 404)

    async def test_sse_streaming_history_truncation_contextvars_and_pagination(self) -> None:
        created = await asgi_request(
            "POST",
            "/chats",
            json_body={"title": "Gemma Audit", "thinking_level": "high", "model": "gemma-4-31b-it"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        chat_id = created.json()["id"]

        captured_calls: list[dict] = []
        captured_ctx: dict = {}

        def fake_gemma_chat(thinking_level="medium", model=None, history=None):
            fake = _FakeAsyncChat(
                ['[{"title": "SQLi", ', '"severity": "HIGH"}]'],
                capture_context=captured_ctx,
            )
            captured_calls.append({"thinking_level": thinking_level, "model": model, "history": history, "fake": fake})
            return fake

        with (
            patch.object(chat_service, "CHAT_HISTORY_LIMIT", 2),
            patch.object(chat_service, "create_gemma_chat", side_effect=fake_gemma_chat),
        ):
            turn1 = await asgi_request(
                "POST",
                f"/chats/{chat_id}/messages",
                json_body={"content": "Prompt 1"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(turn1.status_code, 200)
            self.assertIn("text/event-stream", turn1.headers.get("content-type", ""))

            events1 = turn1.sse_events()
            self.assertEqual([e[0] for e in events1], ["chunk", "chunk", "done"])
            done_data = events1[-1][1]
            self.assertEqual(done_data["chat_id"], chat_id)
            self.assertEqual(done_data["parsed"], [{"title": "SQLi", "severity": "HIGH"}])
            self.assertEqual(captured_calls[0]["thinking_level"], "high")
            self.assertEqual(captured_calls[0]["model"], "gemma-4-31b-it")
            self.assertEqual(captured_calls[0]["history"], [])
            self.assertNotIn(f"chat_lock:{chat_id}", self.redis.data)

            # Verify tools.py ContextVars were set during streaming and reset afterward
            self.assertEqual(captured_ctx["chat_id"], chat_id)
            self.assertEqual(captured_ctx["user_id"], self.user_a)
            self.assertIs(captured_ctx["chat_session"], captured_calls[0]["fake"])
            self.assertEqual(captured_ctx["chat_history"], [{"role": "user", "content": "Prompt 1"}])
            self.assertIsNotNone(captured_ctx["event_loop"])
            self.assertIsNone(tools_module.current_chat_id.get())
            self.assertIsNone(tools_module.current_user_id.get())
            self.assertIsNone(tools_module.current_chat_session.get())
            self.assertIsNone(tools_module.current_chat_history.get())
            self.assertIsNone(tools_module.current_event_loop.get())

            # Turn 2 and Turn 3 -> Turn 3 must receive ONLY the latest 2 messages in chronological order
            await asgi_request(
                "POST",
                f"/chats/{chat_id}/messages",
                json_body={"content": "Prompt 2"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            await asgi_request(
                "POST",
                f"/chats/{chat_id}/messages",
                json_body={"content": "Prompt 3"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )

            history_turn3 = captured_calls[2]["history"]
            self.assertEqual(len(history_turn3), 2)
            self.assertEqual([h.role for h in history_turn3], ["user", "model"])
            self.assertEqual(history_turn3[0].parts[0].text, "Prompt 2")

        # GET /chats/{chat_id} supports message_limit & message_offset across all 6 messages
        page = await asgi_request(
            "GET",
            f"/chats/{chat_id}?message_limit=2&message_offset=2",
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(page.status_code, 200)
        self.assertEqual([m["role"] for m in page.json()["messages"]], ["user", "model"])
        self.assertEqual(page.json()["messages"][0]["content"], "Prompt 2")

    async def test_busy_lock_delete_empty_response_error_and_disconnect_cleanup(self) -> None:
        created = await asgi_request(
            "POST",
            "/chats",
            json_body={"title": "Lock Test"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        chat_id = created.json()["id"]

        # 1. Pre-existing lock -> 409 CHAT_BUSY on both POST /messages and DELETE /chats/{id}, without burning rate limit
        await self.redis.set(f"chat_lock:{chat_id}", "other-worker-token", nx=True, ex=320)
        busy = await asgi_request(
            "POST",
            f"/chats/{chat_id}/messages",
            json_body={"content": "Concurrent"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(busy.status_code, 409)
        self.assertEqual(busy.json()["detail"]["code"], "CHAT_BUSY")
        self.assertEqual(self.redis.data.get(f"chat_lock:{chat_id}"), "other-worker-token")
        self.assertNotIn(f"chat_rl:{self.user_a}", self.redis.data)

        busy_del = await asgi_request("DELETE", f"/chats/{chat_id}", cookies={ACCESS_COOKIE_NAME: self.token_a})
        self.assertEqual(busy_del.status_code, 409)
        self.assertEqual(busy_del.json()["detail"]["code"], "CHAT_BUSY")
        await self.redis.delete(f"chat_lock:{chat_id}")

        # 2. Empty model response -> emits EMPTY_RESPONSE error, saves ZERO messages, releases lock
        with patch.object(
            chat_service,
            "create_gemma_chat",
            side_effect=lambda **_: _FakeAsyncChat(["   ", "\n"]),
        ):
            empty_res = await asgi_request(
                "POST",
                f"/chats/{chat_id}/messages",
                json_body={"content": "Empty trigger"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(empty_res.status_code, 200)
            events = empty_res.sse_events()
            self.assertEqual([e[0] for e in events], ["chunk", "chunk", "error"])
            self.assertEqual(events[-1][1]["code"], "EMPTY_RESPONSE")
            self.assertEqual(self.messages, [])
            self.assertNotIn(f"chat_lock:{chat_id}", self.redis.data)

        # 3. Model error mid-stream -> emits redacted MODEL_ERROR, saves ZERO orphaned user messages, releases lock
        with patch.object(
            chat_service,
            "create_gemma_chat",
            side_effect=lambda **_: _FakeAsyncChat(["partial"], error=RuntimeError("upstream failure")),
        ):
            err_res = await asgi_request(
                "POST",
                f"/chats/{chat_id}/messages",
                json_body={"content": "Trigger error"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(err_res.status_code, 200)
            events = err_res.sse_events()
            self.assertEqual([e[0] for e in events], ["chunk", "error"])
            self.assertEqual(events[1][1]["code"], "MODEL_ERROR")
            self.assertNotIn("upstream failure", err_res.body.decode("utf-8"))
            self.assertEqual(self.messages, [])
            self.assertNotIn(f"chat_lock:{chat_id}", self.redis.data)

        # 4. Client disconnect (CancelledError) mid-stream -> saves ZERO orphaned user messages, releases lock & ContextVars
        with patch.object(
            chat_service,
            "create_gemma_chat",
            side_effect=lambda **_: _FakeAsyncChat(["partial"], error=asyncio.CancelledError()),
        ):
            service = chat_service.ChatModuleService(
                FakeChatAsyncSession(self.chats, self.messages),
                self.redis,
            )
            chat_obj, history, lock_token = await service.prepare_message_stream(
                self.user_a,
                chat_id,
            )
            gen = service.stream_message_reply(chat_obj, history, "Disconnect test", lock_token)
            first = await gen.__anext__()
            self.assertIn("event: chunk", first)
            with self.assertRaises(asyncio.CancelledError):
                await gen.__anext__()
            self.assertEqual(self.messages, [])
            self.assertNotIn(f"chat_lock:{chat_id}", self.redis.data)
            self.assertIsNone(tools_module.current_chat_id.get())

    async def test_per_user_rate_limit_isolation(self) -> None:
        chat_a = (
            await asgi_request("POST", "/chats", json_body={}, cookies={ACCESS_COOKIE_NAME: self.token_a})
        ).json()["id"]
        chat_b = (
            await asgi_request("POST", "/chats", json_body={}, cookies={ACCESS_COOKIE_NAME: self.token_b})
        ).json()["id"]

        with (
            patch.object(chat_service, "CHAT_RATE_LIMIT_REQUESTS", 1),
            patch.object(chat_service, "create_gemma_chat", side_effect=lambda **_: _FakeAsyncChat(["[]"])),
        ):
            ok_a = await asgi_request(
                "POST",
                f"/chats/{chat_a}/messages",
                json_body={"content": "First"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(ok_a.status_code, 200)
            self.assertEqual(self.redis.ttls.get(f"chat_rl:{self.user_a}"), 60)

            limited_a = await asgi_request(
                "POST",
                f"/chats/{chat_a}/messages",
                json_body={"content": "Second"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(limited_a.status_code, 429)
            self.assertEqual(limited_a.json()["detail"]["code"], "RATE_LIMIT_EXCEEDED")
            self.assertIn("retry-after", limited_a.headers)
            self.assertNotIn(f"chat_lock:{chat_a}", self.redis.data)

            # User B is unaffected by User A's rate limit
            ok_b = await asgi_request(
                "POST",
                f"/chats/{chat_b}/messages",
                json_body={"content": "User B turn"},
                cookies={ACCESS_COOKIE_NAME: self.token_b},
            )
            self.assertEqual(ok_b.status_code, 200)

    async def test_schema_minimization_and_postgres_ddl(self) -> None:
        from pydantic import BaseModel

        defined_schemas = [
            name
            for name, obj in vars(chat_schema).items()
            if isinstance(obj, type) and issubclass(obj, BaseModel) and obj is not BaseModel
        ]
        self.assertEqual(
            set(defined_schemas),
            {
                "CreateChatRequestSchema",
                "UpdateChatRequestSchema",
                "SendMessageRequestSchema",
                "GetChatMessageResponseSchema",
                "GetChatResponseSchema",
                "FilterChatResponseSchema",
                "DeleteChatResponseSchema",
                "SubmitChatAnswerRequestSchema",
                "GetChatAnswerResponseSchema",
                "ChatImageAttachmentSchema",
                "GetChatQuotasResponseSchema",
            },
        )
        self.assertNotIn("schema", vars(chat_service))
        self.assertFalse(hasattr(ChatModel, "messages"))
        self.assertFalse(hasattr(ChatMessageModel, "chat"))

        chats_ddl = str(CreateTable(ChatModel.__table__).compile(dialect=postgresql.dialect()))
        msgs_ddl = str(CreateTable(ChatMessageModel.__table__).compile(dialect=postgresql.dialect()))
        self.assertIn("CREATE TABLE chats", chats_ddl)
        self.assertIn("model VARCHAR(100) NOT NULL", chats_ddl)
        self.assertIn("repo_url VARCHAR(300)", chats_ddl)
        self.assertIn("FOREIGN KEY(user_id) REFERENCES users (id) ON DELETE CASCADE", chats_ddl)
        self.assertIn("CREATE TABLE chat_messages", msgs_ddl)
        self.assertIn("FOREIGN KEY(chat_id) REFERENCES chats (id) ON DELETE CASCADE", msgs_ddl)

    async def test_chat_query_answer_and_sse_events(self) -> None:
        chat_a = (
            await asgi_request("POST", "/chats", json_body={"title": "Query Chat"}, cookies={ACCESS_COOKIE_NAME: self.token_a})
        ).json()["id"]
        other_chat_a = (
            await asgi_request("POST", "/chats", json_body={"title": "Other Chat"}, cookies={ACCESS_COOKIE_NAME: self.token_a})
        ).json()["id"]
        qid = str(uuid.uuid4())

        # Unauthenticated rejected
        unauth_ans = await asgi_request(
            "POST",
            f"/chats/{chat_a}/answer",
            json_body={"question_id": qid, "answer": "yes"},
        )
        self.assertEqual(unauth_ans.status_code, 401)
        unauth_sse = await asgi_request("GET", f"/chats/{chat_a}/events")
        self.assertEqual(unauth_sse.status_code, 401)

        # User B cannot access User A's chat events or answer -> 404
        b_ans = await asgi_request(
            "POST",
            f"/chats/{chat_a}/answer",
            json_body={"question_id": qid, "answer": "yes"},
            cookies={ACCESS_COOKIE_NAME: self.token_b},
        )
        self.assertEqual(b_ans.status_code, 404)
        b_sse = await asgi_request(
            "GET",
            f"/chats/{chat_a}/events",
            cookies={ACCESS_COOKIE_NAME: self.token_b},
        )
        self.assertEqual(b_sse.status_code, 404)

        # Missing question -> 404 QUESTION_NOT_FOUND
        missing_q = await asgi_request(
            "POST",
            f"/chats/{chat_a}/answer",
            json_body={"question_id": qid, "answer": "yes"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(missing_q.status_code, 404)
        self.assertEqual(missing_q.json()["detail"]["code"], "QUESTION_NOT_FOUND")

        # Seed pending question and an active lock for chat_a
        await self.redis.set(f"chat_lock:{chat_a}", "active-lock", nx=True, ex=10)
        await self.redis.set(
            f"specguard:question:{qid}:meta",
            json.dumps({"chat_id": chat_a, "user_id": self.user_a, "question": "Confirm?"}),
        )
        await self.redis.set(
            f"specguard:chat:{chat_a}:pending_query",
            json.dumps(
                {
                    "type": "user_query",
                    "chat_id": chat_a,
                    "user_id": self.user_a,
                    "question_id": qid,
                    "question": "Confirm?",
                }
            ),
        )

        # Submitting against another chat -> 403 QUESTION_FORBIDDEN
        wrong_chat = await asgi_request(
            "POST",
            f"/chats/{other_chat_a}/answer",
            json_body={"question_id": qid, "answer": "yes"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(wrong_chat.status_code, 403)
        self.assertEqual(wrong_chat.json()["detail"]["code"], "QUESTION_FORBIDDEN")

        # Blank answer -> 422
        blank_ans = await asgi_request(
            "POST",
            f"/chats/{chat_a}/answer",
            json_body={"question_id": qid, "answer": "   "},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(blank_ans.status_code, 422)

        # Valid answer -> 200, RPUSHed to Redis, pending_query deleted, active lock TTL refreshed
        ok_res = await asgi_request(
            "POST",
            f"/chats/{chat_a}/answer",
            json_body={"question_id": qid, "answer": "  Yes, enforce it  "},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(ok_res.status_code, 200)
        self.assertEqual(
            ok_res.json(),
            {"status": "delivered", "chat_id": chat_a, "question_id": qid},
        )
        self.assertEqual(self.redis.lists.get(f"specguard:question:{qid}:answer"), ["Yes, enforce it"])
        self.assertNotIn(f"specguard:chat:{chat_a}:pending_query", self.redis.data)
        self.assertEqual(self.redis.ttls.get(f"chat_lock:{chat_a}"), chat_service.CHAT_LOCK_TTL_SECONDS)

        # Re-submitting same question_id -> 404 QUESTION_NOT_FOUND
        replay_ans = await asgi_request(
            "POST",
            f"/chats/{chat_a}/answer",
            json_body={"question_id": qid, "answer": "again"},
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(replay_ans.status_code, 404)

        # SSE replay + deduplication of identical Pub/Sub event
        replay_qid = str(uuid.uuid4())
        pending_payload = json.dumps(
            {
                "type": "user_query",
                "chat_id": chat_a,
                "user_id": self.user_a,
                "question_id": replay_qid,
                "question": "Replayed question?",
            }
        )
        timeout_payload = json.dumps(
            {
                "type": "user_query_timeout",
                "chat_id": chat_a,
                "user_id": self.user_a,
                "question_id": replay_qid,
            }
        )
        await self.redis.set(f"specguard:chat:{chat_a}:pending_query", pending_payload)
        self.redis.pubsub_messages = [
            {"data": pending_payload},
            {"data": timeout_payload},
        ]

        service = chat_service.ChatModuleService(
            FakeChatAsyncSession(self.chats, self.messages),
            self.redis,
        )
        chat_obj = await service.prepare_event_stream(self.user_a, chat_a)
        steps = 0

        async def _is_disconnected() -> bool:
            nonlocal steps
            steps += 1
            return steps > 2

        chunks: list[str] = []
        async for chunk in service.stream_query_events(chat_obj, _is_disconnected):
            chunks.append(chunk)

        joined = "".join(chunks)
        self.assertEqual(joined.count("event: user_query\n"), 1)
        self.assertIn("Replayed question?", joined)
        self.assertIn("event: user_query_timeout\n", joined)

    async def test_multimodal_images_qa_persistence_abort_cleanup_and_quotas(self) -> None:
        chat_id = (
            await asgi_request(
                "POST",
                "/chats",
                json_body={"title": "Multimodal & Quotas", "thinking_level": "medium"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
        ).json()["id"]

        # 1. Invalid image MIME & invalid base64 -> 422
        bad_mime = await asgi_request(
            "POST",
            f"/chats/{chat_id}/messages",
            json_body={
                "content": "Check screenshot",
                "images": [{"name": "a.svg", "mime_type": "image/svg+xml", "data_base64": "AAAA"}],
            },
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(bad_mime.status_code, 422)

        bad_b64 = await asgi_request(
            "POST",
            f"/chats/{chat_id}/messages",
            json_body={
                "content": "Check screenshot",
                "images": [{"name": "a.png", "mime_type": "image/png", "data_base64": "not-an-image"}],
            },
            cookies={ACCESS_COOKIE_NAME: self.token_a},
        )
        self.assertEqual(bad_b64.status_code, 422)

        # 2. Valid tiny PNG image-only message (empty content) forwards Part.from_bytes & persists Q&A turns
        buf = io.BytesIO()
        Image.new("RGB", (2, 2), color=(255, 0, 0)).save(buf, format="PNG")
        png_b64 = base64.b64encode(buf.getvalue()).decode("ascii")

        seen_inputs: list = []

        class _QAFakeChat:
            async def send_message_stream(self, message):
                seen_inputs.append(message)
                hist = tools_module.current_chat_history.get()
                assert isinstance(hist, list)
                hist.append({"role": "assistant_tool_call", "tool": "query_user", "question": "Is auth required?"})
                hist.append({"role": "user_tool_reply", "tool": "query_user", "answer": "Yes, JWT cookie."})

                async def _gen():
                    yield _FakeChunk("[]")

                return _gen()

        with patch.object(chat_service, "create_gemma_chat", side_effect=lambda **_: _QAFakeChat()):
            img_res = await asgi_request(
                "POST",
                f"/chats/{chat_id}/messages",
                json_body={
                    "content": "",
                    "images": [{"name": "ui.png", "mime_type": "image/png", "data_base64": f"data:image/png;base64,{png_b64}"}],
                },
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(img_res.status_code, 200)
            self.assertEqual(img_res.sse_events()[-1][0], "done")

        self.assertIsInstance(seen_inputs[0], list)
        self.assertEqual(len(seen_inputs[0]), 2)
        self.assertEqual(seen_inputs[0][1].inline_data.mime_type, "image/png")

        detail = await asgi_request("GET", f"/chats/{chat_id}", cookies={ACCESS_COOKIE_NAME: self.token_a})
        self.assertEqual(detail.status_code, 200)
        msgs = detail.json()["messages"]
        self.assertEqual([m["role"] for m in msgs], ["user", "model", "user", "model"])
        self.assertIn("[Attached images: ui.png]", msgs[0]["content"])
        self.assertEqual(msgs[1]["content"], "Is auth required?")
        self.assertEqual(msgs[2]["content"], "Yes, JWT cookie.")
        self.assertEqual(msgs[3]["content"], "[]")

        # 3. Quotas endpoint reflects remaining budget & reset restores it
        q_res = await asgi_request("GET", "/chats/quotas", cookies={ACCESS_COOKIE_NAME: self.token_a})
        self.assertEqual(q_res.status_code, 200)
        self.assertEqual(q_res.json()["medium"], {"used": 1, "limit": 7, "remaining": 6})

        reset_res = await asgi_request("POST", "/chats/quotas/reset", cookies={ACCESS_COOKIE_NAME: self.token_a})
        self.assertEqual(reset_res.status_code, 200)
        self.assertEqual(reset_res.json()["medium"], {"used": 0, "limit": 7, "remaining": 7})

        # 4. Aborting stream while query_user is pending cleans up pending_query & pushes cancel sentinel
        pending_qid = str(uuid.uuid4())
        await self.redis.set(
            f"specguard:chat:{chat_id}:pending_query",
            json.dumps({"question_id": pending_qid}),
        )
        await self.redis.set(
            f"specguard:question:{pending_qid}:meta",
            json.dumps({"chat_id": chat_id}),
        )

        with patch.object(
            chat_service,
            "create_gemma_chat",
            side_effect=lambda **_: _FakeAsyncChat(["partial"], error=asyncio.CancelledError()),
        ):
            service = chat_service.ChatModuleService(
                FakeChatAsyncSession(self.chats, self.messages),
                self.redis,
            )
            chat_obj, history, lock_token = await service.prepare_message_stream(self.user_a, chat_id)
            gen = service.stream_message_reply(chat_obj, history, "Cancel mid-query", lock_token)
            await gen.__anext__()
            with self.assertRaises(asyncio.CancelledError):
                await gen.__anext__()

        self.assertNotIn(f"specguard:chat:{chat_id}:pending_query", self.redis.data)
        self.assertNotIn(f"specguard:question:{pending_qid}:meta", self.redis.data)
        self.assertEqual(
            self.redis.lists.get(f"specguard:question:{pending_qid}:answer"),
            [tools_module.QUERY_USER_CANCEL_SENTINEL],
        )
        self.assertTrue(
            any(
                ch == f"specguard:chat:{chat_id}:events"
                and json.loads(msg).get("type") == "user_query_timeout"
                and json.loads(msg).get("question_id") == pending_qid
                for ch, msg in self.redis.published
            )
        )

    async def test_thinking_effort_shared_budget_and_no_tier_switch_bypass(self) -> None:
        self.assertEqual(chat_service.THINKING_EFFORT_BUDGET, 70)
        self.assertEqual(chat_service.THINKING_EFFORT_COSTS, {"low": 7, "medium": 10, "high": 14})

        with patch.object(
            chat_service,
            "create_gemma_chat",
            side_effect=lambda **_: _FakeAsyncChat(["[]"]),
        ):
            # 1. High effort: 5 prompts allowed, 6th blocked, switching to low (or new low chat) still blocked
            high_chat = (
                await asgi_request(
                    "POST",
                    "/chats",
                    json_body={"title": "High Chat", "thinking_level": "high"},
                    cookies={ACCESS_COOKIE_NAME: self.token_a},
                )
            ).json()["id"]

            for idx in range(5):
                res = await asgi_request(
                    "POST",
                    f"/chats/{high_chat}/messages",
                    json_body={"content": f"High prompt {idx + 1}"},
                    cookies={ACCESS_COOKIE_NAME: self.token_a},
                )
                self.assertEqual(res.status_code, 200)

            sixth_high = await asgi_request(
                "POST",
                f"/chats/{high_chat}/messages",
                json_body={"content": "High prompt 6"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(sixth_high.status_code, 429)
            self.assertEqual(sixth_high.json()["detail"]["code"], "THINKING_EFFORT_LIMIT_EXCEEDED")
            self.assertIn("retry-after", sixth_high.headers)
            self.assertNotIn(f"chat_lock:{high_chat}", self.redis.data)

            # Switch same chat to low -> still blocked
            patched = await asgi_request(
                "PATCH",
                f"/chats/{high_chat}",
                json_body={"thinking_level": "low"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(patched.status_code, 200)

            after_switch_low = await asgi_request(
                "POST",
                f"/chats/{high_chat}/messages",
                json_body={"content": "Bypass attempt on low"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(after_switch_low.status_code, 429)
            self.assertEqual(after_switch_low.json()["detail"]["code"], "THINKING_EFFORT_LIMIT_EXCEEDED")

            # New low chat for same user -> still blocked
            new_low_chat = (
                await asgi_request(
                    "POST",
                    "/chats",
                    json_body={"title": "New Low Chat", "thinking_level": "low"},
                    cookies={ACCESS_COOKIE_NAME: self.token_a},
                )
            ).json()["id"]
            new_low_attempt = await asgi_request(
                "POST",
                f"/chats/{new_low_chat}/messages",
                json_body={"content": "New chat bypass attempt"},
                cookies={ACCESS_COOKIE_NAME: self.token_a},
            )
            self.assertEqual(new_low_attempt.status_code, 429)
            self.assertEqual(new_low_attempt.json()["detail"]["code"], "THINKING_EFFORT_LIMIT_EXCEEDED")

            # User B is unaffected
            chat_b = (
                await asgi_request(
                    "POST",
                    "/chats",
                    json_body={"title": "User B Low", "thinking_level": "low"},
                    cookies={ACCESS_COOKIE_NAME: self.token_b},
                )
            ).json()["id"]
            ok_b = await asgi_request(
                "POST",
                f"/chats/{chat_b}/messages",
                json_body={"content": "User B prompt"},
                cookies={ACCESS_COOKIE_NAME: self.token_b},
            )
            self.assertEqual(ok_b.status_code, 200)

            # 2. Medium effort: 7 prompts allowed, 8th blocked, switching to low blocked
            user_m = str(uuid.uuid4())
            token_m = create_access_token(user_m)
            med_chat = (
                await asgi_request(
                    "POST",
                    "/chats",
                    json_body={"title": "Medium Chat", "thinking_level": "medium"},
                    cookies={ACCESS_COOKIE_NAME: token_m},
                )
            ).json()["id"]
            for idx in range(7):
                res = await asgi_request(
                    "POST",
                    f"/chats/{med_chat}/messages",
                    json_body={"content": f"Med prompt {idx + 1}"},
                    cookies={ACCESS_COOKIE_NAME: token_m},
                )
                self.assertEqual(res.status_code, 200)

            eighth_med = await asgi_request(
                "POST",
                f"/chats/{med_chat}/messages",
                json_body={"content": "Med prompt 8"},
                cookies={ACCESS_COOKIE_NAME: token_m},
            )
            self.assertEqual(eighth_med.status_code, 429)
            await asgi_request(
                "PATCH",
                f"/chats/{med_chat}",
                json_body={"thinking_level": "low"},
                cookies={ACCESS_COOKIE_NAME: token_m},
            )
            med_to_low = await asgi_request(
                "POST",
                f"/chats/{med_chat}/messages",
                json_body={"content": "Med to low"},
                cookies={ACCESS_COOKIE_NAME: token_m},
            )
            self.assertEqual(med_to_low.status_code, 429)

            # 3. Low effort: 10 prompts allowed, 11th blocked
            user_l = str(uuid.uuid4())
            token_l = create_access_token(user_l)
            low_chat = (
                await asgi_request(
                    "POST",
                    "/chats",
                    json_body={"title": "Low Chat", "thinking_level": "low"},
                    cookies={ACCESS_COOKIE_NAME: token_l},
                )
            ).json()["id"]
            for idx in range(10):
                res = await asgi_request(
                    "POST",
                    f"/chats/{low_chat}/messages",
                    json_body={"content": f"Low prompt {idx + 1}"},
                    cookies={ACCESS_COOKIE_NAME: token_l},
                )
                self.assertEqual(res.status_code, 200)

            eleventh_low = await asgi_request(
                "POST",
                f"/chats/{low_chat}/messages",
                json_body={"content": "Low prompt 11"},
                cookies={ACCESS_COOKIE_NAME: token_l},
            )
            self.assertEqual(eleventh_low.status_code, 429)

            # 4. Mixed usage: 4 high (56) + 2 low (14) = 70, 3rd low blocked
            user_mix = str(uuid.uuid4())
            token_mix = create_access_token(user_mix)
            mix_chat = (
                await asgi_request(
                    "POST",
                    "/chats",
                    json_body={"title": "Mix Chat", "thinking_level": "high"},
                    cookies={ACCESS_COOKIE_NAME: token_mix},
                )
            ).json()["id"]
            for idx in range(4):
                res = await asgi_request(
                    "POST",
                    f"/chats/{mix_chat}/messages",
                    json_body={"content": f"Mix high {idx + 1}"},
                    cookies={ACCESS_COOKIE_NAME: token_mix},
                )
                self.assertEqual(res.status_code, 200)

            await asgi_request(
                "PATCH",
                f"/chats/{mix_chat}",
                json_body={"thinking_level": "low"},
                cookies={ACCESS_COOKIE_NAME: token_mix},
            )
            for idx in range(2):
                res = await asgi_request(
                    "POST",
                    f"/chats/{mix_chat}/messages",
                    json_body={"content": f"Mix low {idx + 1}"},
                    cookies={ACCESS_COOKIE_NAME: token_mix},
                )
                self.assertEqual(res.status_code, 200)

            third_mix_low = await asgi_request(
                "POST",
                f"/chats/{mix_chat}/messages",
                json_body={"content": "Mix low 3"},
                cookies={ACCESS_COOKIE_NAME: token_mix},
            )
            self.assertEqual(third_mix_low.status_code, 429)

        # 5. Failed/empty stream refunds effort budget
        user_refund = str(uuid.uuid4())
        token_refund = create_access_token(user_refund)
        refund_chat = (
            await asgi_request(
                "POST",
                "/chats",
                json_body={"title": "Refund Chat", "thinking_level": "high"},
                cookies={ACCESS_COOKIE_NAME: token_refund},
            )
        ).json()["id"]
        with patch.object(
            chat_service,
            "create_gemma_chat",
            side_effect=lambda **_: _FakeAsyncChat(["   "]),
        ):
            empty_res = await asgi_request(
                "POST",
                f"/chats/{refund_chat}/messages",
                json_body={"content": "Empty response"},
                cookies={ACCESS_COOKIE_NAME: token_refund},
            )
            self.assertEqual(empty_res.status_code, 200)
            self.assertNotIn(f"chat_effort_budget:{user_refund}", self.redis.data)


if __name__ == "__main__":
    unittest.main()
