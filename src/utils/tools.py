import asyncio
import base64
import concurrent.futures
import json
import os
import re
import uuid
import xml.etree.ElementTree as ET
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any
from urllib.parse import parse_qs, quote, urlparse

import requests
from bs4 import BeautifulSoup
from redis import Redis as SyncRedis
from sqlalchemy import DateTime, UUID, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.pool import NullPool

from src.utils.database import AsyncSessionLocal, Base, DATABASE_URL
from src.utils.redis import REDIS_URL


QUERY_USER_TIMEOUT_SECONDS = int(os.getenv("QUERY_USER_TIMEOUT_SECONDS", "300"))
QUERY_USER_CANCEL_SENTINEL = "__SPECGUARD_CANCELLED__"
SEARCH_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
GITHUB_REPO_RE = re.compile(r"^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$")
GITHUB_REF_RE = re.compile(r"^[A-Za-z0-9._/-]+$")
GITHUB_MAX_FILE_CHARS = 24000
GITHUB_MAX_PATCH_PER_FILE_CHARS = 8000
GITHUB_MAX_TOTAL_PATCH_CHARS = 40000

current_chat_id: ContextVar[str | None] = ContextVar("current_chat_id", default=None)
current_user_id: ContextVar[str | None] = ContextVar("current_user_id", default=None)
current_chat_session: ContextVar[Any | None] = ContextVar("current_chat_session", default=None)
current_chat_history: ContextVar[list[dict[str, Any]] | None] = ContextVar("current_chat_history", default=None)
current_event_loop: ContextVar[asyncio.AbstractEventLoop | None] = ContextVar("current_event_loop", default=None)


class InjectionAlert(Base):
    __tablename__ = "injection_alerts"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)

    user_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), index=True, nullable=False)

    chat_history: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)

    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        index=True,
        nullable=False,
    )


def query_user(question: str) -> str:
    """Raise a single focused, open-ended free-text prompt to the user and block until they reply."""
    cleaned_question = question.strip()
    if not cleaned_question:
        return "Error: question must not be empty."

    chat_id = current_chat_id.get()
    user_id = current_user_id.get()
    if not chat_id:
        raise RuntimeError("current_chat_id is not set; cannot send query_user interruption to frontend.")

    question_id = str(uuid.uuid4())
    now_iso = datetime.now(timezone.utc).isoformat()

    channel = f"specguard:chat:{chat_id}:events"
    pending_key = f"specguard:chat:{chat_id}:pending_query"
    meta_key = f"specguard:question:{question_id}:meta"
    answer_key = f"specguard:question:{question_id}:answer"

    event_payload = {
        "type": "user_query",
        "chat_id": chat_id,
        "user_id": user_id,
        "question_id": question_id,
        "question": cleaned_question,
        "timestamp": now_iso,
    }

    sync_redis = SyncRedis.from_url(REDIS_URL, decode_responses=True)
    try:
        sync_redis.set(pending_key, json.dumps(event_payload), ex=QUERY_USER_TIMEOUT_SECONDS)
        sync_redis.set(
            meta_key,
            json.dumps({"chat_id": chat_id, "user_id": user_id, "question": cleaned_question}),
            ex=QUERY_USER_TIMEOUT_SECONDS,
        )
        sync_redis.publish(channel, json.dumps(event_payload))

        result = sync_redis.blpop(answer_key, timeout=QUERY_USER_TIMEOUT_SECONDS)
        if result is None:
            sync_redis.publish(
                channel,
                json.dumps(
                    {
                        "type": "user_query_timeout",
                        "chat_id": chat_id,
                        "user_id": user_id,
                        "question_id": question_id,
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    }
                ),
            )
            return (
                "[No user response received within timeout. "
                "Proceed with available code context and record any unresolved points in assumptions.]"
            )

        answer = str(result[1]).strip()
        if answer == QUERY_USER_CANCEL_SENTINEL:
            return "[Review stream cancelled by client.]"
    finally:
        sync_redis.delete(meta_key, answer_key)
        raw_pending = sync_redis.get(pending_key)
        if raw_pending:
            try:
                if json.loads(raw_pending).get("question_id") == question_id:
                    sync_redis.delete(pending_key)
            except (ValueError, TypeError):
                pass
        sync_redis.close()

    history_list = current_chat_history.get()
    if isinstance(history_list, list):
        history_list.append(
            {
                "role": "assistant_tool_call",
                "tool": "query_user",
                "question_id": question_id,
                "question": cleaned_question,
                "timestamp": now_iso,
            }
        )
        history_list.append(
            {
                "role": "user_tool_reply",
                "tool": "query_user",
                "question_id": question_id,
                "answer": answer,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )

    return answer


def google_search(query: str, num_results: int = 5) -> dict[str, Any]:
    """Search the public web without external API keys and return titles, URLs, and snippets."""
    cleaned_query = query.strip()
    if not cleaned_query:
        return {"query": "", "source": None, "results": [], "error": "Query must not be empty."}

    limit = max(1, min(int(num_results), 10))
    headers = {
        "User-Agent": SEARCH_USER_AGENT,
        "Accept-Language": "en-US,en;q=0.9",
    }

    results: list[dict[str, str]] = []
    source: str | None = None
    last_error: str | None = None

    # Primary: DuckDuckGo HTML endpoint (no API key required)
    try:
        resp = requests.post(
            "https://html.duckduckgo.com/html/",
            data={"q": cleaned_query},
            headers=headers,
            timeout=10,
        )
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")

        for item in soup.select(".result"):
            link_tag = item.select_one("a.result__a")
            if link_tag is None:
                continue

            title = link_tag.get_text(" ", strip=True)
            href = str(link_tag.get("href", "")).strip()
            if "uddg=" in href:
                uddg_values = parse_qs(urlparse(href).query).get("uddg")
                if uddg_values:
                    href = uddg_values[0]

            snippet_tag = item.select_one(".result__snippet")
            snippet = snippet_tag.get_text(" ", strip=True) if snippet_tag else ""

            if title and href:
                results.append({"title": title, "url": href, "snippet": snippet})
                if len(results) >= limit:
                    break

        if results:
            source = "duckduckgo_html"
    except Exception as exc:
        last_error = str(exc)

    # Fallback: Bing Search RSS endpoint (no API key required)
    if not results:
        try:
            resp = requests.get(
                "https://www.bing.com/search",
                params={"q": cleaned_query, "format": "rss"},
                headers=headers,
                timeout=10,
            )
            resp.raise_for_status()
            root = ET.fromstring(resp.content)

            for entry in root.findall(".//item"):
                title = (entry.findtext("title") or "").strip()
                link = (entry.findtext("link") or "").strip()
                snippet = (entry.findtext("description") or "").strip()

                if title and link:
                    results.append({"title": title, "url": link, "snippet": snippet})
                    if len(results) >= limit:
                        break

            if results:
                source = "bing_rss"
                last_error = None
        except Exception as exc:
            last_error = str(exc)

    response: dict[str, Any] = {
        "query": cleaned_query,
        "source": source,
        "results": results,
    }
    if not results and last_error:
        response["error"] = last_error

    return response


def injection_alert(reason: str, suspicious_content: str = "") -> dict[str, Any]:
    """Log a detected prompt-injection attempt and save chat history, user_id, and timestamp to PostgreSQL."""
    raw_user_id = current_user_id.get()
    if not raw_user_id:
        raise RuntimeError("current_user_id is not set; cannot persist injection_alert.")

    parsed_user_id = raw_user_id if isinstance(raw_user_id, uuid.UUID) else uuid.UUID(str(raw_user_id))
    alert_timestamp = datetime.now(timezone.utc)

    serialized_history: list[dict[str, Any]] = []
    chat_session = current_chat_session.get()
    if chat_session is not None and hasattr(chat_session, "get_history"):
        for entry in chat_session.get_history():
            if hasattr(entry, "model_dump"):
                serialized_history.append(entry.model_dump(mode="json"))
            elif isinstance(entry, dict):
                serialized_history.append(dict(entry))
            else:
                serialized_history.append({"content": str(entry)})

    extra_history = current_chat_history.get()
    if extra_history is not None:
        for entry in extra_history:
            item = dict(entry) if isinstance(entry, dict) else {"content": str(entry)}
            if item not in serialized_history:
                serialized_history.append(item)

    serialized_history.append(
        {
            "role": "system_alert",
            "event": "prompt_injection_detected",
            "reason": reason.strip(),
            "suspicious_content": suspicious_content.strip(),
            "recorded_at": alert_timestamp.isoformat(),
        }
    )

    alert_record = InjectionAlert(
        id=uuid.uuid4(),
        user_id=parsed_user_id,
        chat_history=serialized_history,
        timestamp=alert_timestamp,
    )

    async def _persist_with_app_session() -> None:
        async with AsyncSessionLocal() as db:
            db.add(alert_record)
            await db.commit()

    async def _persist_with_isolated_engine() -> None:
        temp_engine = create_async_engine(DATABASE_URL, poolclass=NullPool)
        temp_session_maker = async_sessionmaker(bind=temp_engine, expire_on_commit=False)
        try:
            async with temp_session_maker() as db:
                db.add(alert_record)
                await db.commit()
        finally:
            await temp_engine.dispose()

    try:
        running_loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
    except RuntimeError:
        running_loop = None

    target_loop = current_event_loop.get()
    if target_loop is not None and target_loop.is_running() and target_loop is not running_loop:
        asyncio.run_coroutine_threadsafe(_persist_with_app_session(), target_loop).result(timeout=30)
    elif running_loop is None:
        asyncio.run(_persist_with_isolated_engine())
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(lambda: asyncio.run(_persist_with_isolated_engine())).result(timeout=30)

    return {
        "status": "logged",
        "alert_id": str(alert_record.id),
        "user_id": str(parsed_user_id),
        "timestamp": alert_timestamp.isoformat(),
    }


def fetch_github_pr(repo: str, pr_number: int) -> dict[str, Any]:
    """Fetch GitHub pull request metadata and changed file patches for code review."""
    cleaned_repo = repo.strip()
    for prefix in ("https://github.com/", "http://github.com/", "https://www.github.com/", "http://www.github.com/"):
        if cleaned_repo.lower().startswith(prefix):
            cleaned_repo = cleaned_repo[len(prefix):]
            break
    cleaned_repo = cleaned_repo.strip("/")
    if cleaned_repo.endswith(".git"):
        cleaned_repo = cleaned_repo[:-4]

    if not GITHUB_REPO_RE.match(cleaned_repo):
        return {"repo": repo, "pr_number": pr_number, "error": "Invalid repository format. Expected 'owner/repo'."}

    if not isinstance(pr_number, int) or pr_number < 1:
        return {"repo": cleaned_repo, "pr_number": pr_number, "error": "pr_number must be a positive integer."}

    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "SpecGuard-Server",
    }
    github_token = os.getenv("GITHUB_TOKEN", "").strip()
    if github_token:
        headers["Authorization"] = f"Bearer {github_token}"

    try:
        pr_resp = requests.get(
            f"https://api.github.com/repos/{cleaned_repo}/pulls/{pr_number}",
            headers=headers,
            timeout=15,
        )
        pr_resp.raise_for_status()
        pr_data = pr_resp.json()

        files_resp = requests.get(
            f"https://api.github.com/repos/{cleaned_repo}/pulls/{pr_number}/files",
            params={"per_page": 100},
            headers=headers,
            timeout=15,
        )
        files_resp.raise_for_status()
        files_data = files_resp.json()

        files: list[dict[str, Any]] = []
        total_patch_chars = 0
        for entry in files_data:
            patch = entry.get("patch") or ""
            truncated = False

            if len(patch) > GITHUB_MAX_PATCH_PER_FILE_CHARS:
                patch = patch[:GITHUB_MAX_PATCH_PER_FILE_CHARS] + "\n... [patch truncated]"
                truncated = True

            remaining_budget = GITHUB_MAX_TOTAL_PATCH_CHARS - total_patch_chars
            if remaining_budget <= 0:
                patch = "... [patch omitted due to total diff budget]"
                truncated = True
            elif len(patch) > remaining_budget:
                patch = patch[:remaining_budget] + "\n... [patch truncated]"
                truncated = True

            total_patch_chars += len(patch)
            files.append(
                {
                    "filename": entry.get("filename"),
                    "status": entry.get("status"),
                    "additions": entry.get("additions", 0),
                    "deletions": entry.get("deletions", 0),
                    "truncated": truncated,
                    "patch": patch,
                }
            )

        body_text = pr_data.get("body") or ""
        if len(body_text) > 8000:
            body_text = body_text[:8000] + "\n... [body truncated]"

        return {
            "repo": cleaned_repo,
            "pr_number": pr_number,
            "title": pr_data.get("title"),
            "body": body_text,
            "state": pr_data.get("state"),
            "base_ref": (pr_data.get("base") or {}).get("ref"),
            "base_sha": (pr_data.get("base") or {}).get("sha"),
            "head_ref": (pr_data.get("head") or {}).get("ref"),
            "head_sha": (pr_data.get("head") or {}).get("sha"),
            "file_count": len(files),
            "files": files,
        }
    except Exception as exc:
        return {"repo": cleaned_repo, "pr_number": pr_number, "error": str(exc)}


def fetch_github_file(repo: str, path: str, ref: str = "HEAD") -> dict[str, Any]:
    """Fetch a repository file or directory listing from GitHub at a given branch, tag, or commit SHA."""
    cleaned_repo = repo.strip()
    for prefix in ("https://github.com/", "http://github.com/", "https://www.github.com/", "http://www.github.com/"):
        if cleaned_repo.lower().startswith(prefix):
            cleaned_repo = cleaned_repo[len(prefix):]
            break
    cleaned_repo = cleaned_repo.strip("/")
    if cleaned_repo.endswith(".git"):
        cleaned_repo = cleaned_repo[:-4]

    if not GITHUB_REPO_RE.match(cleaned_repo):
        return {"repo": repo, "path": path, "ref": ref, "error": "Invalid repository format. Expected 'owner/repo'."}

    cleaned_path = path.strip().lstrip("/")
    if not cleaned_path or ".." in cleaned_path.split("/"):
        return {"repo": cleaned_repo, "path": path, "ref": ref, "error": "Invalid file path."}

    cleaned_ref = (ref or "HEAD").strip()
    if not GITHUB_REF_RE.match(cleaned_ref):
        return {"repo": cleaned_repo, "path": cleaned_path, "ref": ref, "error": "Invalid git ref."}

    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "SpecGuard-Server",
    }
    github_token = os.getenv("GITHUB_TOKEN", "").strip()
    if github_token:
        headers["Authorization"] = f"Bearer {github_token}"

    try:
        resp = requests.get(
            f"https://api.github.com/repos/{cleaned_repo}/contents/{quote(cleaned_path, safe='/')}",
            params={"ref": cleaned_ref},
            headers=headers,
            timeout=15,
        )
        resp.raise_for_status()
        data = resp.json()

        if isinstance(data, list):
            return {
                "repo": cleaned_repo,
                "path": cleaned_path,
                "ref": cleaned_ref,
                "type": "dir",
                "entries": [
                    {
                        "name": item.get("name"),
                        "path": item.get("path"),
                        "type": item.get("type"),
                    }
                    for item in data[:100]
                ],
            }

        content = ""
        truncated = False
        if data.get("encoding") == "base64" and data.get("content"):
            content = base64.b64decode(data["content"]).decode("utf-8", errors="replace")
            if len(content) > GITHUB_MAX_FILE_CHARS:
                content = content[:GITHUB_MAX_FILE_CHARS] + "\n... [file truncated]"
                truncated = True

        return {
            "repo": cleaned_repo,
            "path": cleaned_path,
            "ref": cleaned_ref,
            "type": "file",
            "sha": data.get("sha"),
            "size": data.get("size"),
            "truncated": truncated,
            "content": content,
        }
    except Exception as exc:
        return {"repo": cleaned_repo, "path": cleaned_path, "ref": cleaned_ref, "error": str(exc)}


TOOLS = [query_user, google_search, injection_alert, fetch_github_pr, fetch_github_file]