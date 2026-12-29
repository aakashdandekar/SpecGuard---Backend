import asyncio
import base64
import json
import logging
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import datetime, timedelta, timezone

from fastapi import HTTPException, status
from google.genai.types import Content, Part
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.chatmodule.model import ChatMessageModel, ChatModel
from src.utils.database import AsyncSessionLocal
from src.utils.gemma import ALLOWED_MODELS, MODEL, chat as create_gemma_chat, resolve_thinking_level
from src.utils.tools import (
    QUERY_USER_CANCEL_SENTINEL,
    current_chat_history,
    current_chat_id,
    current_chat_session,
    current_event_loop,
    current_user_id,
)


logger = logging.getLogger(__name__)

CHAT_HISTORY_LIMIT = 40
CHAT_RATE_LIMIT_REQUESTS = 20
CHAT_RATE_LIMIT_WINDOW_SECONDS = 60
CHAT_LOCK_TTL_SECONDS = 320
THINKING_EFFORT_BUDGET = 70
THINKING_EFFORT_COSTS: dict[str, int] = {
    "low": 7,
    "medium": 10,
    "high": 14,
}
THINKING_EFFORT_WINDOW_SECONDS = 86400

_RELEASE_LOCK_LUA = (
    "if redis.call('get', KEYS[1]) == ARGV[1] "
    "then return redis.call('del', KEYS[1]) else return 0 end"
)

_ATOMIC_RATE_LIMIT_LUA = (
    "local c = redis.call('incr', KEYS[1]) "
    "if c == 1 or redis.call('ttl', KEYS[1]) == -1 then "
    "redis.call('expire', KEYS[1], ARGV[1]) end "
    "return c"
)

_ATOMIC_EFFORT_BUDGET_LUA = (
    "local current = tonumber(redis.call('get', KEYS[1]) or '0') "
    "local cost = tonumber(ARGV[1]) "
    "local budget = tonumber(ARGV[2]) "
    "local window = tonumber(ARGV[3]) "
    "if current + cost > budget then return -1 end "
    "local next_val = redis.call('incrby', KEYS[1], cost) "
    "if current == 0 or redis.call('ttl', KEYS[1]) == -1 then "
    "redis.call('expire', KEYS[1], window) end "
    "return next_val"
)

_REFUND_EFFORT_BUDGET_LUA = (
    "local current = tonumber(redis.call('get', KEYS[1]) or '0') "
    "local cost = tonumber(ARGV[1]) "
    "if current <= cost then redis.call('del', KEYS[1]) return 0 end "
    "return redis.call('decrby', KEYS[1], cost)"
)


class ChatModuleService:
    def __init__(self, db: AsyncSession | None, redis: Redis | None) -> None:
        if not db or not redis:
            raise ValueError("Dependencies not provided in ChatModuleService")

        self.db: AsyncSession = db
        self.redis: Redis = redis

    async def create_chat(
        self,
        user_id: str | uuid.UUID,
        title: str | None = None,
        thinking_level: str = "medium",
        model: str | None = None,
        repo_url: str | None = None,
    ) -> ChatModel:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        try:
            resolve_thinking_level(thinking_level)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))

        selected_model = model.strip() if model and model.strip() else MODEL

        if selected_model not in ALLOWED_MODELS:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Unsupported model. Choose from: {', '.join(ALLOWED_MODELS)}",
            )

        chat = ChatModel(
            user_id=parsed_user_id,
            title=title.strip() if title else "New Chat",
            thinking_level=thinking_level.strip().lower(),
            model=selected_model,
            repo_url=repo_url.strip() if repo_url else None,
        )

        self.db.add(chat)
        await self.db.commit()
        await self.db.refresh(chat)

        return chat

    async def list_chats(
        self,
        user_id: str | uuid.UUID,
        limit: int = 20,
        offset: int = 0,
    ) -> tuple[list[ChatModel], int]:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        total_result = await self.db.execute(
            select(func.count(ChatModel.id)).where(ChatModel.user_id == parsed_user_id)
        )
        total = int(total_result.scalar_one() or 0)

        chats_result = await self.db.execute(
            select(ChatModel)
            .where(ChatModel.user_id == parsed_user_id)
            .order_by(ChatModel.updated_at.desc())
            .limit(limit)
            .offset(offset)
        )
        chats = list(chats_result.scalars().all())

        return chats, total

    async def get_chat(
        self,
        user_id: str | uuid.UUID,
        chat_id: str | uuid.UUID,
        message_limit: int = 100,
        message_offset: int = 0,
    ) -> tuple[ChatModel, list[ChatMessageModel]]:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        try:
            parsed_chat_id = chat_id if isinstance(chat_id, uuid.UUID) else uuid.UUID(str(chat_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        chat_result = await self.db.execute(
            select(ChatModel).where(
                ChatModel.id == parsed_chat_id,
                ChatModel.user_id == parsed_user_id,
            )
        )
        chat = chat_result.scalar_one_or_none()

        if chat is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        messages_result = await self.db.execute(
            select(ChatMessageModel)
            .where(ChatMessageModel.chat_id == chat.id)
            .order_by(ChatMessageModel.created_at.asc())
            .limit(message_limit)
            .offset(message_offset)
        )
        messages = list(messages_result.scalars().all())

        return chat, messages

    async def update_chat(
        self,
        user_id: str | uuid.UUID,
        chat_id: str | uuid.UUID,
        title: str | None = None,
        thinking_level: str | None = None,
        model: str | None = None,
        repo_url: str | None = None,
    ) -> ChatModel:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        try:
            parsed_chat_id = chat_id if isinstance(chat_id, uuid.UUID) else uuid.UUID(str(chat_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        chat_result = await self.db.execute(
            select(ChatModel).where(
                ChatModel.id == parsed_chat_id,
                ChatModel.user_id == parsed_user_id,
            )
        )
        chat = chat_result.scalar_one_or_none()

        if chat is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        if title is not None:
            chat.title = title.strip()

        if thinking_level is not None:
            try:
                resolve_thinking_level(thinking_level)
            except ValueError as exc:
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))

            chat.thinking_level = thinking_level.strip().lower()

        if model is not None:
            cleaned_model = model.strip()

            if cleaned_model not in ALLOWED_MODELS:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Unsupported model. Choose from: {', '.join(ALLOWED_MODELS)}",
                )

            chat.model = cleaned_model

        if repo_url is not None:
            chat.repo_url = repo_url.strip()

        chat.updated_at = datetime.now(timezone.utc)

        await self.db.commit()
        await self.db.refresh(chat)

        return chat

    async def get_effort_quotas(self, user_id: str | uuid.UUID) -> dict[str, dict[str, int]]:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        raw = await self.redis.get(f"chat_effort_budget:{parsed_user_id}")
        used_budget = min(int(raw), THINKING_EFFORT_BUDGET) if raw is not None else 0
        remaining_budget = max(0, THINKING_EFFORT_BUDGET - used_budget)

        quotas: dict[str, dict[str, int]] = {}
        for level, cost in THINKING_EFFORT_COSTS.items():
            limit = THINKING_EFFORT_BUDGET // cost
            remaining = remaining_budget // cost
            quotas[level] = {
                "used": max(0, limit - remaining),
                "limit": limit,
                "remaining": remaining,
            }

        return quotas

    async def reset_effort_quotas(self, user_id: str | uuid.UUID) -> dict[str, dict[str, int]]:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        await self.redis.delete(f"chat_effort_budget:{parsed_user_id}")
        return await self.get_effort_quotas(parsed_user_id)

    async def delete_chat(
        self,
        user_id: str | uuid.UUID,
        chat_id: str | uuid.UUID,
    ) -> None:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        try:
            parsed_chat_id = chat_id if isinstance(chat_id, uuid.UUID) else uuid.UUID(str(chat_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        chat_result = await self.db.execute(
            select(ChatModel).where(
                ChatModel.id == parsed_chat_id,
                ChatModel.user_id == parsed_user_id,
            )
        )
        chat = chat_result.scalar_one_or_none()

        if chat is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        if await self.redis.exists(f"chat_lock:{chat.id}"):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={"code": "CHAT_BUSY", "message": "Cannot delete chat while a response is being generated"},
            )

        await self.db.delete(chat)
        await self.db.commit()

    async def prepare_message_stream(
        self,
        user_id: str | uuid.UUID,
        chat_id: str | uuid.UUID,
    ) -> tuple[ChatModel, list[Content], str]:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        try:
            parsed_chat_id = chat_id if isinstance(chat_id, uuid.UUID) else uuid.UUID(str(chat_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        chat_result = await self.db.execute(
            select(ChatModel).where(
                ChatModel.id == parsed_chat_id,
                ChatModel.user_id == parsed_user_id,
            )
        )
        chat = chat_result.scalar_one_or_none()

        if chat is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        lock_key = f"chat_lock:{chat.id}"
        lock_token = str(uuid.uuid4())
        acquired = await self.redis.set(lock_key, lock_token, nx=True, ex=CHAT_LOCK_TTL_SECONDS)

        if not acquired:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={"code": "CHAT_BUSY", "message": "A response is already being generated for this chat"},
            )

        rl_key = f"chat_rl:{parsed_user_id}"
        count = await self.redis.eval(_ATOMIC_RATE_LIMIT_LUA, 1, rl_key, CHAT_RATE_LIMIT_WINDOW_SECONDS)

        if int(count) > CHAT_RATE_LIMIT_REQUESTS:
            await self.redis.eval(_RELEASE_LOCK_LUA, 1, lock_key, lock_token)

            ttl = await self.redis.ttl(rl_key)
            retry_after = str(ttl if ttl and ttl > 0 else CHAT_RATE_LIMIT_WINDOW_SECONDS)

            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail={"code": "RATE_LIMIT_EXCEEDED", "message": "Too many chat requests"},
                headers={"Retry-After": retry_after},
            )

        effort_cost = THINKING_EFFORT_COSTS.get(
            chat.thinking_level,
            THINKING_EFFORT_COSTS["medium"],
        )
        budget_key = f"chat_effort_budget:{parsed_user_id}"
        used_budget = await self.redis.eval(
            _ATOMIC_EFFORT_BUDGET_LUA,
            1,
            budget_key,
            effort_cost,
            THINKING_EFFORT_BUDGET,
            THINKING_EFFORT_WINDOW_SECONDS,
        )

        if int(used_budget) < 0:
            await self.redis.eval(_RELEASE_LOCK_LUA, 1, lock_key, lock_token)

            ttl = await self.redis.ttl(budget_key)
            retry_after = str(ttl if ttl and ttl > 0 else THINKING_EFFORT_WINDOW_SECONDS)

            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail={
                    "code": "THINKING_EFFORT_LIMIT_EXCEEDED",
                    "message": "Prompt limit reached for your thinking effort budget.",
                },
                headers={"Retry-After": retry_after},
            )

        try:
            history_result = await self.db.execute(
                select(ChatMessageModel)
                .where(ChatMessageModel.chat_id == chat.id)
                .order_by(ChatMessageModel.created_at.desc())
                .limit(CHAT_HISTORY_LIMIT)
            )
            recent_messages = list(reversed(history_result.scalars().all()))

            history_contents = [
                Content(role=m.role, parts=[Part.from_text(text=m.content)])
                for m in recent_messages
            ]
        except Exception:
            await self.redis.eval(_REFUND_EFFORT_BUDGET_LUA, 1, budget_key, effort_cost)
            await self.redis.eval(_RELEASE_LOCK_LUA, 1, lock_key, lock_token)
            raise

        return chat, history_contents, lock_token

    async def stream_message_reply(
        self,
        chat: ChatModel,
        history: list[Content],
        content: str,
        lock_token: str,
        images: list[dict[str, str]] | None = None,
    ) -> AsyncGenerator[str, None]:
        lock_key = f"chat_lock:{chat.id}"
        cleaned_content = content.strip()
        effort_cost = THINKING_EFFORT_COSTS.get(
            chat.thinking_level,
            THINKING_EFFORT_COSTS["medium"],
        )
        budget_key = f"chat_effort_budget:{chat.user_id}"
        persisted = False

        gemma_chat = create_gemma_chat(
            thinking_level=chat.thinking_level,
            model=chat.model,
            history=history,
        )

        stored_user_content = cleaned_content
        if images:
            img_note = f"[Attached images: {', '.join(img['name'] for img in images)}]"
            stored_user_content = f"{cleaned_content}\n\n{img_note}".strip() if cleaned_content else img_note

        turn_history: list[dict[str, str]] = [{"role": "user", "content": stored_user_content}]

        t_chat_id = current_chat_id.set(str(chat.id))
        t_user = current_user_id.set(str(chat.user_id))
        t_chat_session = current_chat_session.set(gemma_chat)
        t_history = current_chat_history.set(turn_history)
        t_loop = current_event_loop.set(asyncio.get_running_loop())

        try:
            chunks: list[str] = []

            if images:
                prompt_text = cleaned_content or "Review the attached image(s)."
                gemma_input: str | list[Part] = [Part.from_text(text=prompt_text)]
                for img in images:
                    gemma_input.append(
                        Part.from_bytes(
                            data=base64.b64decode(img["data_base64"]),
                            mime_type=img["mime_type"],
                        )
                    )
            else:
                gemma_input = cleaned_content

            async for chunk in await gemma_chat.send_message_stream(gemma_input):
                text = getattr(chunk, "text", None) or ""

                if text:
                    chunks.append(text)
                    yield f"event: chunk\ndata: {json.dumps({'text': text})}\n\n"

            full_content = "".join(chunks)

            if not full_content.strip():
                err_payload = {"code": "EMPTY_RESPONSE", "message": "Model returned an empty response"}
                yield f"event: error\ndata: {json.dumps(err_payload)}\n\n"
                return

            parsed = None

            try:
                candidate = json.loads(full_content)

                if isinstance(candidate, (list, dict)):
                    parsed = candidate
            except (ValueError, TypeError):
                parsed = None

            async with AsyncSessionLocal() as session:
                chat_res = await session.execute(select(ChatModel).where(ChatModel.id == chat.id))
                db_chat = chat_res.scalar_one_or_none()

                if db_chat is None:
                    err_payload = {"code": "CHAT_NOT_FOUND", "message": "Chat no longer exists"}
                    yield f"event: error\ndata: {json.dumps(err_payload)}\n\n"
                    return

                now = datetime.now(timezone.utc)
                db_chat.updated_at = now

                step_idx = 0
                user_msg = ChatMessageModel(
                    chat_id=chat.id,
                    role="user",
                    content=stored_user_content,
                    created_at=now + timedelta(microseconds=step_idx),
                )
                session.add(user_msg)
                step_idx += 1

                for item in turn_history:
                    if item.get("tool") != "query_user":
                        continue

                    if item.get("role") == "assistant_tool_call" and item.get("question"):
                        session.add(
                            ChatMessageModel(
                                chat_id=chat.id,
                                role="model",
                                content=item["question"],
                                created_at=now + timedelta(microseconds=step_idx),
                            )
                        )
                        step_idx += 1
                    elif item.get("role") == "user_tool_reply" and item.get("answer"):
                        session.add(
                            ChatMessageModel(
                                chat_id=chat.id,
                                role="user",
                                content=item["answer"],
                                created_at=now + timedelta(microseconds=step_idx),
                            )
                        )
                        step_idx += 1

                assistant_msg = ChatMessageModel(
                    chat_id=chat.id,
                    role="model",
                    content=full_content,
                    created_at=now + timedelta(microseconds=step_idx),
                )
                session.add(assistant_msg)
                await session.commit()
                persisted = True
                await session.refresh(assistant_msg)
                assistant_msg_id = assistant_msg.id

            done_payload = {
                "message_id": str(assistant_msg_id),
                "chat_id": str(chat.id),
                "content": full_content,
                "parsed": parsed,
            }

            yield f"event: done\ndata: {json.dumps(done_payload)}\n\n"

        except asyncio.CancelledError:
            raise

        except Exception:
            logger.exception("Gemma stream failed for chat %s", chat.id)

            err_payload = {"code": "MODEL_ERROR", "message": "Failed to generate response"}
            yield f"event: error\ndata: {json.dumps(err_payload)}\n\n"

        finally:
            current_chat_id.reset(t_chat_id)
            current_user_id.reset(t_user)
            current_chat_session.reset(t_chat_session)
            current_chat_history.reset(t_history)
            current_event_loop.reset(t_loop)

            pending_key = f"specguard:chat:{chat.id}:pending_query"
            pending_raw = await self.redis.get(pending_key)
            if isinstance(pending_raw, str):
                try:
                    qid = json.loads(pending_raw).get("question_id")
                except (ValueError, TypeError):
                    qid = None
                await self.redis.delete(pending_key)
                if qid:
                    await self.redis.delete(f"specguard:question:{qid}:meta")
                    answer_key = f"specguard:question:{qid}:answer"
                    await self.redis.rpush(answer_key, QUERY_USER_CANCEL_SENTINEL)
                    await self.redis.expire(answer_key, 60)
                    await self.redis.publish(
                        f"specguard:chat:{chat.id}:events",
                        json.dumps(
                            {
                                "type": "user_query_timeout",
                                "chat_id": str(chat.id),
                                "user_id": str(chat.user_id),
                                "question_id": qid,
                                "timestamp": datetime.now(timezone.utc).isoformat(),
                            }
                        ),
                    )

            if not persisted:
                await self.redis.eval(_REFUND_EFFORT_BUDGET_LUA, 1, budget_key, effort_cost)

            await self.redis.eval(_RELEASE_LOCK_LUA, 1, lock_key, lock_token)

    async def prepare_event_stream(
        self,
        user_id: str | uuid.UUID,
        chat_id: str | uuid.UUID,
    ) -> ChatModel:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        try:
            parsed_chat_id = chat_id if isinstance(chat_id, uuid.UUID) else uuid.UUID(str(chat_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        chat_result = await self.db.execute(
            select(ChatModel).where(
                ChatModel.id == parsed_chat_id,
                ChatModel.user_id == parsed_user_id,
            )
        )
        chat = chat_result.scalar_one_or_none()

        if chat is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        return chat

    async def stream_query_events(
        self,
        chat: ChatModel,
        is_disconnected: Callable[[], Awaitable[bool]],
    ) -> AsyncGenerator[str, None]:
        chat_id = str(chat.id)
        user_id = str(chat.user_id)
        channel = f"specguard:chat:{chat_id}:events"
        pending_key = f"specguard:chat:{chat_id}:pending_query"

        pubsub = self.redis.pubsub()
        await pubsub.subscribe(channel)
        replayed_qid: str | None = None

        try:
            pending_raw = await self.redis.get(pending_key)
            if isinstance(pending_raw, str):
                try:
                    pending = json.loads(pending_raw)
                except json.JSONDecodeError:
                    pending = None

                if isinstance(pending, dict) and pending.get("user_id") in (None, user_id):
                    replayed_qid = pending.get("question_id")
                    yield f"event: user_query\ndata: {pending_raw}\n\n"

            while not await is_disconnected():
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=15.0)
                if message is None:
                    yield ": ping\n\n"
                    continue

                raw_data = message.get("data")
                if not isinstance(raw_data, str):
                    continue

                try:
                    payload = json.loads(raw_data)
                except json.JSONDecodeError:
                    continue

                if not isinstance(payload, dict) or payload.get("user_id") not in (None, user_id):
                    continue

                event_type = payload.get("type", "message")
                if event_type == "user_query" and replayed_qid and payload.get("question_id") == replayed_qid:
                    replayed_qid = None
                    continue

                yield f"event: {event_type}\ndata: {raw_data}\n\n"
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    async def submit_query_answer(
        self,
        user_id: str | uuid.UUID,
        chat_id: str | uuid.UUID,
        question_id: str,
        answer: str,
    ) -> tuple[uuid.UUID, str]:
        try:
            parsed_user_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid user ID")

        try:
            parsed_chat_id = chat_id if isinstance(chat_id, uuid.UUID) else uuid.UUID(str(chat_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        chat_result = await self.db.execute(
            select(ChatModel).where(
                ChatModel.id == parsed_chat_id,
                ChatModel.user_id == parsed_user_id,
            )
        )
        chat = chat_result.scalar_one_or_none()

        if chat is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Chat not found")

        chat_id_str = str(chat.id)
        owner_id = str(chat.user_id)
        meta_key = f"specguard:question:{question_id}:meta"
        meta_raw = await self.redis.get(meta_key)

        if not meta_raw:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"code": "QUESTION_NOT_FOUND", "message": "Question does not exist or has expired"},
            )

        meta = json.loads(meta_raw)
        if meta.get("chat_id") != chat_id_str or meta.get("user_id") not in (None, owner_id):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail={"code": "QUESTION_FORBIDDEN", "message": "Not authorized to answer this question"},
            )

        consumed = await self.redis.getdel(meta_key)
        if not consumed:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"code": "QUESTION_NOT_FOUND", "message": "Question does not exist or has expired"},
            )

        answer_key = f"specguard:question:{question_id}:answer"
        await self.redis.rpush(answer_key, answer)
        await self.redis.expire(answer_key, 60)
        await self.redis.delete(f"specguard:chat:{chat_id_str}:pending_query")

        lock_key = f"chat_lock:{chat.id}"
        if await self.redis.exists(lock_key):
            await self.redis.expire(lock_key, CHAT_LOCK_TTL_SECONDS)

        return chat.id, question_id
