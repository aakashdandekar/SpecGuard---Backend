from __future__ import annotations

import fnmatch
import json
import os
import subprocess
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from http.cookies import SimpleCookie

# Set required env vars before importing app modules.
os.environ.setdefault("SECRET_KEY", "test-secret-key-for-auth-suite")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/specguard_test")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("COOKIE_SECURE", "false")
os.environ.setdefault("COOKIE_SAMESITE", "lax")
os.environ.setdefault("GEMMA_API_KEY", "test-gemma-key")

from jose import jwt
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateTable

import main as app_main
from src.authmodule import schema as auth_schema
from src.authmodule import service as auth_service
from src.authmodule.model import AuthModel
from src.utils.auth import (
    ACCESS_COOKIE_NAME,
    ALGORITHM,
    SECRET_KEY,
    create_access_token,
    create_refresh_token,
)
from src.utils.database import get_db
from src.utils.redis import get_redis


class _FakePgOrigError(Exception):
    def __init__(self, message: str, pgcode: str) -> None:
        super().__init__(message)
        self.pgcode = pgcode


class _FakeScalarResult:
    def __init__(self, value: AuthModel | None) -> None:
        self._value = value

    def scalar_one_or_none(self) -> AuthModel | None:
        return self._value


class FakeAsyncSession:
    def __init__(
        self,
        store: dict[uuid.UUID, AuthModel],
        *,
        fail_select_1: bool = False,
        fail_user_lookup: bool = False,
    ) -> None:
        self.store = store
        self.fail_select_1 = fail_select_1
        self.fail_user_lookup = fail_user_lookup
        self._pending_add: list[AuthModel] = []
        self._pending_delete: list[AuthModel] = []

    def add(self, obj: AuthModel) -> None:
        self._pending_add.append(obj)

    async def delete(self, obj: AuthModel) -> None:
        self._pending_delete.append(obj)

    async def execute(self, stmt) -> _FakeScalarResult:
        if getattr(stmt, "text", None) == "SELECT 1":
            if self.fail_select_1:
                raise ConnectionError("secret-postgres-host:5432 connection refused")
            return _FakeScalarResult(None)

        if self.fail_user_lookup:
            raise ConnectionError("temporary db blip")

        compiled = stmt.compile()
        params = compiled.params
        if "email_1" in params:
            target_email = params["email_1"]
            match = next((u for u in self.store.values() if u.email == target_email), None)
            if match is None:
                match = next((u for u in self._pending_add if u.email == target_email), None)
            return _FakeScalarResult(match)
        if "id_1" in params:
            target_id = params["id_1"]
            return _FakeScalarResult(self.store.get(target_id))
        return _FakeScalarResult(None)

    async def flush(self) -> None:
        now = datetime.now(timezone.utc)
        for obj in self._pending_add:
            if obj.id is None:
                obj.id = uuid.uuid4()
            if obj.created_at is None:
                obj.created_at = now
            obj.updated_at = now
            if any(u.email == obj.email and u.id != obj.id for u in self.store.values()):
                raise IntegrityError("INSERT", {}, _FakePgOrigError("duplicate email", "23505"))

    async def commit(self) -> None:
        await self.flush()
        now = datetime.now(timezone.utc)

        for obj in self._pending_add:
            self.store[obj.id] = obj
        self._pending_add.clear()

        for obj in self._pending_delete:
            self.store.pop(obj.id, None)
        self._pending_delete.clear()

        for obj in self.store.values():
            if any(u.email == obj.email and u.id != obj.id for u in self.store.values()):
                raise IntegrityError("UPDATE", {}, _FakePgOrigError("duplicate email", "23505"))
            obj.updated_at = now

    async def rollback(self) -> None:
        self._pending_add.clear()
        self._pending_delete.clear()

    async def refresh(self, obj: AuthModel) -> None:
        return None


class FakeRedis:
    def __init__(self, *, fail_ping: bool = False, fail_set: bool = False) -> None:
        self.data: dict[str, str] = {}
        self.sets: dict[str, set[str]] = {}
        self.fail_ping = fail_ping
        self.fail_set = fail_set

    async def ping(self) -> bool:
        if self.fail_ping:
            raise ConnectionError("secret-redis-host:6379 refused")
        return True

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        if self.fail_set:
            raise ConnectionError("redis write error")
        self.data[key] = value
        return True

    async def get(self, key: str) -> str | None:
        return self.data.get(key)

    async def getdel(self, key: str) -> str | None:
        return self.data.pop(key, None)

    async def delete(self, *keys: str) -> int:
        deleted = 0
        for key in keys:
            if key in self.data:
                del self.data[key]
                deleted += 1
            if key in self.sets:
                del self.sets[key]
                deleted += 1
        return deleted

    async def sadd(self, key: str, *values: str) -> int:
        target = self.sets.setdefault(key, set())
        before = len(target)
        target.update(values)
        return len(target) - before

    async def srem(self, key: str, *values: str) -> int:
        target = self.sets.get(key)
        if not target:
            return 0
        removed = 0
        for v in values:
            if v in target:
                target.remove(v)
                removed += 1
        return removed

    async def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))

    async def expire(self, key: str, seconds: int) -> bool:
        return True

    async def scan_iter(self, match: str = "*"):
        for key in list(self.data.keys()):
            if fnmatch.fnmatch(key, match):
                yield key


class ASGIResponse:
    def __init__(self, status_code: int, headers: list[tuple[bytes, bytes]], body: bytes) -> None:
        self.status_code = status_code
        self.raw_headers = headers
        self.body = body
        self.headers = {k.decode("latin1").lower(): v.decode("latin1") for k, v in headers}
        self.set_cookies = [v.decode("latin1") for k, v in headers if k.lower() == b"set-cookie"]

    def json(self):
        return json.loads(self.body.decode("utf-8"))

    def cookie_value(self, name: str) -> str | None:
        for header in reversed(self.set_cookies):
            parsed = SimpleCookie()
            parsed.load(header)
            if name in parsed:
                return parsed[name].value
        return None


async def asgi_request(
    method: str,
    path: str,
    *,
    json_body: dict | None = None,
    cookies: dict[str, str] | None = None,
    headers: dict[str, str] | None = None,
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
    if headers:
        for k, v in headers.items():
            req_headers.append((k.lower().encode("latin1"), v.encode("latin1")))

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method.upper(),
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "headers": req_headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    sent_body = False

    async def receive():
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body_bytes, "more_body": False}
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

    await app_main.app(scope, receive, send)
    return ASGIResponse(status_code=status_code, headers=resp_headers, body=b"".join(chunks))


class AuthModuleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.user_store: dict[uuid.UUID, AuthModel] = {}
        self.redis = FakeRedis()
        self.fail_select_1 = False
        self.fail_user_lookup = False

        async def override_get_db():
            yield FakeAsyncSession(
                self.user_store,
                fail_select_1=self.fail_select_1,
                fail_user_lookup=self.fail_user_lookup,
            )

        async def override_get_redis():
            yield self.redis

        app_main.app.dependency_overrides[get_db] = override_get_db
        app_main.app.dependency_overrides[get_redis] = override_get_redis

    def tearDown(self) -> None:
        app_main.app.dependency_overrides.clear()

    async def test_health_check_ok_and_unhealthy_without_leaking_details(self) -> None:
        ok_res = await asgi_request("GET", "/health")
        self.assertEqual(ok_res.status_code, 200)
        self.assertEqual(
            ok_res.json(),
            {
                "message": "Health Check Successful",
                "status": 200,
                "database": "ok",
                "redis": "ok",
            },
        )

        self.redis.fail_ping = True
        fail_redis = await asgi_request("GET", "/health")
        self.assertEqual(fail_redis.status_code, 503)
        self.assertEqual(fail_redis.json()["detail"], "Service Unavailable")
        self.assertNotIn("secret-redis-host", fail_redis.body.decode("utf-8"))

        self.redis.fail_ping = False
        self.fail_select_1 = True
        fail_db = await asgi_request("GET", "/health")
        self.assertEqual(fail_db.status_code, 503)
        self.assertEqual(fail_db.json()["detail"], "Service Unavailable")
        self.assertNotIn("secret-postgres-host", fail_db.body.decode("utf-8"))

    async def test_register_login_and_duplicate_email(self) -> None:
        res = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "  Alice Wonderland ", "email": "  Alice@Example.com ", "password": "Password123!"},
        )
        self.assertEqual(res.status_code, 201)
        data = res.json()
        self.assertEqual(data["name"], "Alice Wonderland")
        self.assertEqual(data["email"], "alice@example.com")
        self.assertNotIn("password", data)

        cookie_token = res.cookie_value(ACCESS_COOKIE_NAME)
        self.assertIsNotNone(cookie_token)
        set_cookie_hdr = res.set_cookies[0].lower()
        self.assertIn("httponly", set_cookie_hdr)
        self.assertIn("path=/", set_cookie_hdr)

        # Refresh token is stored in Redis, not returned in body or cookie
        payload = jwt.decode(cookie_token, SECRET_KEY, algorithms=[ALGORITHM])
        redis_key = f"refresh:{payload['sub']}:{payload['sid']}"
        self.assertIn(redis_key, self.redis.data)
        self.assertIn(payload["sid"], self.redis.sets.get(f"user_sessions:{payload['sub']}", set()))

        # Duplicate registration -> 409
        dup = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Alice", "email": "alice@example.com", "password": "Password123!"},
        )
        self.assertEqual(dup.status_code, 409)

        # Wrong password -> 401
        bad_login = await asgi_request(
            "POST",
            "/auth/login",
            json_body={"email": "alice@example.com", "password": "WrongPassword"},
        )
        self.assertEqual(bad_login.status_code, 401)

        # Valid login -> 200 + new session cookie + name in response
        good_login = await asgi_request(
            "POST",
            "/auth/login",
            json_body={"email": "alice@example.com", "password": "Password123!"},
        )
        self.assertEqual(good_login.status_code, 200)
        self.assertEqual(good_login.json()["name"], "Alice Wonderland")
        self.assertIsNotNone(good_login.cookie_value(ACCESS_COOKIE_NAME))

    async def test_register_rolls_back_db_if_redis_fails(self) -> None:
        self.redis.fail_set = True
        with self.assertRaises(ConnectionError):
            await asgi_request(
                "POST",
                "/auth/register",
                json_body={"name": "Retry User", "email": "retry@example.com", "password": "Password123!"},
            )
        self.assertEqual(self.user_store, {})

        self.redis.fail_set = False
        ok_res = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Retry User", "email": "retry@example.com", "password": "Password123!"},
        )
        self.assertEqual(ok_res.status_code, 201)

    async def test_me_auth_cookie_and_bearer_fallback_and_errors(self) -> None:
        reg = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Bob", "email": "bob@example.com", "password": "Password123!"},
        )
        token = reg.cookie_value(ACCESS_COOKIE_NAME)
        assert token is not None

        # Cookie auth
        me_cookie = await asgi_request("GET", "/auth/me", cookies={ACCESS_COOKIE_NAME: token})
        self.assertEqual(me_cookie.status_code, 200)
        self.assertEqual(me_cookie.json()["name"], "Bob")
        self.assertEqual(me_cookie.json()["email"], "bob@example.com")

        # Bearer fallback
        me_bearer = await asgi_request(
            "GET",
            "/auth/me",
            headers={"Authorization": f"Bearer {token}"},
        )
        self.assertEqual(me_bearer.status_code, 200)

        # Missing token
        missing = await asgi_request("GET", "/auth/me")
        self.assertEqual(missing.status_code, 401)
        self.assertEqual(missing.json()["detail"]["code"], "TOKEN_MISSING")

        # Tampered token
        tampered = await asgi_request("GET", "/auth/me", cookies={ACCESS_COOKIE_NAME: token + "tamper"})
        self.assertEqual(tampered.status_code, 401)
        self.assertEqual(tampered.json()["detail"]["code"], "TOKEN_INVALID")

    async def test_expired_access_token_refresh_grace_db_blip_and_replay_block(self) -> None:
        reg = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Carol", "email": "carol@example.com", "password": "Password123!"},
        )
        user_id = reg.json()["id"]
        sid = str(uuid.uuid4())
        expired_access = create_access_token(user_id, sid=sid, expires_delta=timedelta(seconds=-10))
        valid_refresh = create_refresh_token(user_id, sid=sid)
        old_key = f"refresh:{user_id}:{sid}"
        await self.redis.set(old_key, valid_refresh)

        # 1. Protected endpoint raises TOKEN_EXPIRED and does NOT clear cookie
        me_res = await asgi_request("GET", "/auth/me", cookies={ACCESS_COOKIE_NAME: expired_access})
        self.assertEqual(me_res.status_code, 401)
        self.assertEqual(me_res.json()["detail"]["code"], "TOKEN_EXPIRED")
        self.assertEqual(me_res.set_cookies, [])

        # 2. Transient Postgres blip during /auth/refresh must NOT consume the Redis refresh token
        self.fail_user_lookup = True
        with self.assertRaises(ConnectionError):
            await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: expired_access})
        self.assertIn(old_key, self.redis.data)
        self.fail_user_lookup = False

        # 3. Frontend calls /auth/refresh with expired cookie -> 200 + Pydantic JSON + rotated cookie
        refresh_res = await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: expired_access})
        self.assertEqual(refresh_res.status_code, 200)
        self.assertIn("message", refresh_res.json())
        new_access = refresh_res.cookie_value(ACCESS_COOKIE_NAME)
        self.assertIsNotNone(new_access)
        self.assertNotEqual(new_access, expired_access)
        self.assertNotIn(old_key, self.redis.data)

        new_payload = jwt.decode(new_access, SECRET_KEY, algorithms=[ALGORITHM])
        new_key = f"refresh:{user_id}:{new_payload['sid']}"
        self.assertIn(new_key, self.redis.data)

        # 4. Concurrent/second /auth/refresh within grace window returns the SAME rotated token (no forced logout!)
        concurrent_res = await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: expired_access})
        self.assertEqual(concurrent_res.status_code, 200)
        self.assertEqual(concurrent_res.cookie_value(ACCESS_COOKIE_NAME), new_access)

        # 5. Subsequent /auth/me with rotated cookie succeeds
        me_after = await asgi_request("GET", "/auth/me", cookies={ACCESS_COOKIE_NAME: new_access})
        self.assertEqual(me_after.status_code, 200)

        # 6. Once grace TTL expires, replaying old expired cookie -> 401 REFRESH_TOKEN_REVOKED and clears cookie
        await self.redis.delete(f"refresh_grace:{user_id}:{sid}")
        replay_res = await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: expired_access})
        self.assertEqual(replay_res.status_code, 401)
        self.assertEqual(replay_res.json()["detail"]["code"], "REFRESH_TOKEN_REVOKED")
        self.assertEqual(replay_res.cookie_value(ACCESS_COOKIE_NAME), "")

        # 7. Tampered token against /auth/refresh -> 401 TOKEN_INVALID
        forged_res = await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: expired_access + "x"})
        self.assertEqual(forged_res.status_code, 401)
        self.assertEqual(forged_res.json()["detail"]["code"], "TOKEN_INVALID")

        # 8. Expired refresh token in Redis -> 401 REFRESH_TOKEN_EXPIRED
        exp_sid = str(uuid.uuid4())
        exp_access2 = create_access_token(user_id, sid=exp_sid, expires_delta=timedelta(seconds=-10))
        exp_refresh = create_refresh_token(user_id, sid=exp_sid, expires_delta=timedelta(seconds=-10))
        await self.redis.set(f"refresh:{user_id}:{exp_sid}", exp_refresh)
        exp_res = await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: exp_access2})
        self.assertEqual(exp_res.status_code, 401)
        self.assertEqual(exp_res.json()["detail"]["code"], "REFRESH_TOKEN_EXPIRED")
        self.assertEqual(exp_res.cookie_value(ACCESS_COOKIE_NAME), "")

    async def test_update_me_password_revokes_all_sessions_and_logout_is_per_session(self) -> None:
        reg = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Dave", "email": "dave@example.com", "password": "Password123!"},
        )
        token_device_1 = reg.cookie_value(ACCESS_COOKIE_NAME)
        login2 = await asgi_request(
            "POST",
            "/auth/login",
            json_body={"email": "dave@example.com", "password": "Password123!"},
        )
        token_device_2 = login2.cookie_value(ACCESS_COOKIE_NAME)
        assert token_device_1 and token_device_2

        # Logout device 1 only
        logout1 = await asgi_request("POST", "/auth/logout", cookies={ACCESS_COOKIE_NAME: token_device_1})
        self.assertEqual(logout1.status_code, 200)
        self.assertIn("message", logout1.json())
        self.assertEqual(logout1.cookie_value(ACCESS_COOKIE_NAME), "")

        # Device 1 cannot refresh; Device 2 still can
        r1 = await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: token_device_1})
        self.assertEqual(r1.status_code, 401)
        r2 = await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: token_device_2})
        self.assertEqual(r2.status_code, 200)
        self.assertIn("message", r2.json())
        token_device_2_new = r2.cookie_value(ACCESS_COOKIE_NAME)
        assert token_device_2_new

        # Update name alone -> 200; blank name -> 422; empty body -> 422
        upd_name = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={"name": "  David Updated  "},
            cookies={ACCESS_COOKIE_NAME: token_device_2_new},
        )
        self.assertEqual(upd_name.status_code, 200)
        self.assertEqual(upd_name.json()["name"], "David Updated")

        blank_name = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={"name": "   "},
            cookies={ACCESS_COOKIE_NAME: token_device_2_new},
        )
        self.assertEqual(blank_name.status_code, 422)

        empty_patch = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={},
            cookies={ACCESS_COOKIE_NAME: token_device_2_new},
        )
        self.assertEqual(empty_patch.status_code, 422)

        # Update email
        upd_email = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={"email": "dave.new@example.com"},
            cookies={ACCESS_COOKIE_NAME: token_device_2_new},
        )
        self.assertEqual(upd_email.status_code, 200)
        self.assertEqual(upd_email.json()["email"], "dave.new@example.com")

        # Duplicate email on PATCH /auth/me -> 409
        other_reg = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Taken", "email": "taken@example.com", "password": "Password123!"},
        )
        self.assertEqual(other_reg.status_code, 201)
        dup_email = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={"email": "taken@example.com"},
            cookies={ACCESS_COOKIE_NAME: token_device_2_new},
        )
        self.assertEqual(dup_email.status_code, 409)

        # Update password without current_password -> 422
        missing_cur = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={"new_password": "NewPassword123!"},
            cookies={ACCESS_COOKIE_NAME: token_device_2_new},
        )
        self.assertEqual(missing_cur.status_code, 422)

        # Wrong current_password -> 400
        wrong_cur = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={"current_password": "WrongPassword!", "new_password": "NewPassword123!"},
            cookies={ACCESS_COOKIE_NAME: token_device_2_new},
        )
        self.assertEqual(wrong_cur.status_code, 400)

        # Valid password change -> 200, clears cookie, revokes all of dave's Redis sessions
        dave_id = reg.json()["id"]
        other_id = other_reg.json()["id"]
        upd_pw = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={"current_password": "Password123!", "new_password": "NewPassword123!"},
            cookies={ACCESS_COOKIE_NAME: token_device_2_new},
        )
        self.assertEqual(upd_pw.status_code, 200)
        self.assertEqual(upd_pw.cookie_value(ACCESS_COOKIE_NAME), "")
        self.assertFalse(any(k.startswith(f"refresh:{dave_id}:") for k in self.redis.data))
        self.assertNotIn(f"user_sessions:{dave_id}", self.redis.sets)
        self.assertTrue(any(k.startswith(f"refresh:{other_id}:") for k in self.redis.data))

        # New password logs in; old password fails
        old_login = await asgi_request(
            "POST",
            "/auth/login",
            json_body={"email": "dave.new@example.com", "password": "Password123!"},
        )
        self.assertEqual(old_login.status_code, 401)
        new_login = await asgi_request(
            "POST",
            "/auth/login",
            json_body={"email": "dave.new@example.com", "password": "NewPassword123!"},
        )
        self.assertEqual(new_login.status_code, 200)
        final_token = new_login.cookie_value(ACCESS_COOKIE_NAME)
        assert final_token

        # DELETE /auth/me -> 200, Pydantic JSON, clears cookie, deletes user & Redis sessions
        del_res = await asgi_request("DELETE", "/auth/me", cookies={ACCESS_COOKIE_NAME: final_token})
        self.assertEqual(del_res.status_code, 200)
        self.assertIn("message", del_res.json())
        self.assertEqual(del_res.cookie_value(ACCESS_COOKIE_NAME), "")
        self.assertNotIn(uuid.UUID(dave_id), self.user_store)
        self.assertFalse(any(k.startswith(f"refresh:{dave_id}:") for k in self.redis.data))
        self.assertNotIn(f"user_sessions:{dave_id}", self.redis.sets)

        # Deleted user cannot GET /me or /refresh
        me_gone = await asgi_request("GET", "/auth/me", cookies={ACCESS_COOKIE_NAME: final_token})
        self.assertEqual(me_gone.status_code, 404)
        refresh_gone = await asgi_request("POST", "/auth/refresh", cookies={ACCESS_COOKIE_NAME: final_token})
        self.assertEqual(refresh_gone.status_code, 401)

    async def test_validation_edge_cases_and_direct_service_guards(self) -> None:
        short_pw = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Eve", "email": "eve@example.com", "password": "short"},
        )
        self.assertEqual(short_pw.status_code, 422)

        long_utf8 = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Eve", "email": "eve@example.com", "password": "é" * 40},
        )
        self.assertEqual(long_utf8.status_code, 422)

        service = auth_service.AuthModuleService(FakeAsyncSession(self.user_store), self.redis)
        with self.assertRaises(auth_service.HTTPException) as ctx:
            await service.create_user("Eve", "eve@example.com", "é" * 40)
        self.assertEqual(ctx.exception.status_code, 400)

        # Non-23505 IntegrityError must NOT be masked as 409
        class _BrokenDB(FakeAsyncSession):
            async def commit(self) -> None:
                raise IntegrityError("INSERT", {}, _FakePgOrigError("not null violation", "23502"))

        broken_service = auth_service.AuthModuleService(_BrokenDB(self.user_store), self.redis)
        with self.assertRaises(IntegrityError):
            await broken_service.create_user("Eve", "eve@example.com", "Password123!")

    async def test_cors_and_csrf_origin_protection(self) -> None:
        preflight = await asgi_request(
            "OPTIONS",
            "/auth/login",
            headers={
                "Origin": "http://localhost:3000",
                "Access-Control-Request-Method": "POST",
            },
        )
        self.assertEqual(preflight.status_code, 200)
        self.assertEqual(preflight.headers.get("access-control-allow-origin"), "http://localhost:3000")
        self.assertEqual(preflight.headers.get("access-control-allow-credentials"), "true")

        reg = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Frank", "email": "frank@example.com", "password": "Password123!"},
        )
        token = reg.cookie_value(ACCESS_COOKIE_NAME)
        assert token is not None

        # Cross-site evil Origin with cookie must be rejected (403)
        evil_logout = await asgi_request(
            "POST",
            "/auth/logout",
            cookies={ACCESS_COOKIE_NAME: token},
            headers={"Origin": "https://evil.example.com"},
        )
        self.assertEqual(evil_logout.status_code, 403)
        self.assertEqual(evil_logout.json()["detail"]["code"], "CSRF_ORIGIN_REJECTED")

        # Allowed CORS Origin succeeds
        ok_patch = await asgi_request(
            "PATCH",
            "/auth/me",
            json_body={"name": "Frankie"},
            cookies={ACCESS_COOKIE_NAME: token},
            headers={"Origin": "http://localhost:3000"},
        )
        self.assertEqual(ok_patch.status_code, 200)
        self.assertEqual(ok_patch.json()["name"], "Frankie")

    async def test_samesite_none_requires_secure_and_ddl_compiles(self) -> None:
        env = os.environ.copy()
        env["COOKIE_SAMESITE"] = "none"
        env["COOKIE_SECURE"] = "false"
        proc = subprocess.run(
            [sys.executable, "-c", "import src.utils.auth"],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("COOKIE_SECURE must be true when COOKIE_SAMESITE is none", proc.stderr)

        ddl = str(CreateTable(AuthModel.__table__).compile(dialect=postgresql.dialect()))
        self.assertIn("CREATE TABLE users", ddl)
        self.assertIn("name VARCHAR(100) NOT NULL", ddl)
        self.assertIn("email VARCHAR(100) NOT NULL", ddl)

    async def test_pydantic_schema_minimization_invariants(self) -> None:
        from pydantic import BaseModel

        defined_schemas = [
            name
            for name, obj in vars(auth_schema).items()
            if isinstance(obj, type) and issubclass(obj, BaseModel) and obj is not BaseModel
        ]
        self.assertEqual(
            set(defined_schemas),
            {
                "RegisterAuthRequestSchema",
                "LoginAuthRequestSchema",
                "CreateAuthTokenRequestSchema",
                "UpdateUserRequestSchema",
                "GetUserResponseSchema",
                "GetAuthMessageResponseSchema",
                "GetAuthTokenResponseSchema",
            },
        )
        self.assertNotIn("schema", vars(auth_service))

    async def test_bearer_token_login_and_refresh(self) -> None:
        reg = await asgi_request(
            "POST",
            "/auth/register",
            json_body={"name": "Grace", "email": "grace@example.com", "password": "Password123!"},
        )
        self.assertEqual(reg.status_code, 201)

        token_res = await asgi_request(
            "POST",
            "/auth/token",
            json_body={"email": "grace@example.com", "password": "Password123!"},
        )
        self.assertEqual(token_res.status_code, 200)
        self.assertEqual(token_res.set_cookies, [])
        tok_body = token_res.json()
        self.assertEqual(tok_body["token_type"], "bearer")
        self.assertEqual(tok_body["user"]["email"], "grace@example.com")
        access_token = tok_body["access_token"]

        me_res = await asgi_request(
            "GET",
            "/auth/me",
            headers={"Authorization": f"Bearer {access_token}"},
        )
        self.assertEqual(me_res.status_code, 200)
        self.assertEqual(me_res.json()["email"], "grace@example.com")

        refresh_res = await asgi_request(
            "POST",
            "/auth/token/refresh",
            headers={"Authorization": f"Bearer {access_token}"},
        )
        self.assertEqual(refresh_res.status_code, 200)
        self.assertEqual(refresh_res.set_cookies, [])
        new_token = refresh_res.json()["access_token"]
        self.assertNotEqual(new_token, access_token)

        logout_res = await asgi_request(
            "POST",
            "/auth/logout",
            headers={"Authorization": f"Bearer {new_token}"},
        )
        self.assertEqual(logout_res.status_code, 200)


if __name__ == "__main__":
    unittest.main()
