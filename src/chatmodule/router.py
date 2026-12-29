from fastapi import APIRouter, Depends, Query, Request, status
from fastapi.responses import StreamingResponse
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from src.chatmodule.schema import (
    CreateChatRequestSchema,
    DeleteChatResponseSchema,
    FilterChatResponseSchema,
    GetChatAnswerResponseSchema,
    GetChatMessageResponseSchema,
    GetChatQuotasResponseSchema,
    GetChatResponseSchema,
    SendMessageRequestSchema,
    SubmitChatAnswerRequestSchema,
    UpdateChatRequestSchema,
)
from src.chatmodule.service import ChatModuleService
from src.utils.auth import get_current_user
from src.utils.database import get_db
from src.utils.redis import get_redis


router = APIRouter(prefix="/chats", tags=["Chats"])


def get_chat_service(
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> ChatModuleService:
    return ChatModuleService(db=db, redis=redis)


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    response_model=GetChatResponseSchema,
)
async def create_chat(
    body: CreateChatRequestSchema,
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> GetChatResponseSchema:
    chat = await service.create_chat(
        user_id=user_id,
        title=body.title,
        thinking_level=body.thinking_level,
        model=body.model,
        repo_url=body.repo_url,
    )

    return GetChatResponseSchema(
        id=chat.id,
        user_id=chat.user_id,
        title=chat.title,
        thinking_level=chat.thinking_level,
        model=chat.model,
        repo_url=chat.repo_url,
        created_at=chat.created_at,
        updated_at=chat.updated_at,
    )


@router.get(
    "",
    status_code=status.HTTP_200_OK,
    response_model=FilterChatResponseSchema,
)
async def list_chats(
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> FilterChatResponseSchema:
    chats, total = await service.list_chats(
        user_id=user_id,
        limit=limit,
        offset=offset,
    )

    items = [
        GetChatResponseSchema(
            id=chat.id,
            user_id=chat.user_id,
            title=chat.title,
            thinking_level=chat.thinking_level,
            model=chat.model,
            repo_url=chat.repo_url,
            created_at=chat.created_at,
            updated_at=chat.updated_at,
        )
        for chat in chats
    ]

    return FilterChatResponseSchema(
        items=items,
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get(
    "/quotas",
    status_code=status.HTTP_200_OK,
    response_model=GetChatQuotasResponseSchema,
)
async def get_quotas(
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> GetChatQuotasResponseSchema:
    quotas = await service.get_effort_quotas(user_id=user_id)
    return GetChatQuotasResponseSchema(**quotas)


@router.post(
    "/quotas/reset",
    status_code=status.HTTP_200_OK,
    response_model=GetChatQuotasResponseSchema,
)
async def reset_quotas(
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> GetChatQuotasResponseSchema:
    quotas = await service.reset_effort_quotas(user_id=user_id)
    return GetChatQuotasResponseSchema(**quotas)


@router.get(
    "/{chat_id}",
    status_code=status.HTTP_200_OK,
    response_model=GetChatResponseSchema,
)
async def get_chat(
    chat_id: str,
    message_limit: int = Query(default=100, ge=1, le=500),
    message_offset: int = Query(default=0, ge=0),
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> GetChatResponseSchema:
    chat, messages = await service.get_chat(
        user_id=user_id,
        chat_id=chat_id,
        message_limit=message_limit,
        message_offset=message_offset,
    )

    return GetChatResponseSchema(
        id=chat.id,
        user_id=chat.user_id,
        title=chat.title,
        thinking_level=chat.thinking_level,
        model=chat.model,
        repo_url=chat.repo_url,
        created_at=chat.created_at,
        updated_at=chat.updated_at,
        messages=[GetChatMessageResponseSchema.model_validate(m) for m in messages],
    )


@router.patch(
    "/{chat_id}",
    status_code=status.HTTP_200_OK,
    response_model=GetChatResponseSchema,
)
async def update_chat(
    chat_id: str,
    body: UpdateChatRequestSchema,
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> GetChatResponseSchema:
    chat = await service.update_chat(
        user_id=user_id,
        chat_id=chat_id,
        title=body.title,
        thinking_level=body.thinking_level,
        model=body.model,
        repo_url=body.repo_url,
    )

    return GetChatResponseSchema(
        id=chat.id,
        user_id=chat.user_id,
        title=chat.title,
        thinking_level=chat.thinking_level,
        model=chat.model,
        repo_url=chat.repo_url,
        created_at=chat.created_at,
        updated_at=chat.updated_at,
    )


@router.delete(
    "/{chat_id}",
    status_code=status.HTTP_200_OK,
    response_model=DeleteChatResponseSchema,
)
async def delete_chat(
    chat_id: str,
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> DeleteChatResponseSchema:
    await service.delete_chat(user_id=user_id, chat_id=chat_id)

    return DeleteChatResponseSchema(message="Chat deleted successfully")


@router.post(
    "/{chat_id}/messages",
    status_code=status.HTTP_200_OK,
)
async def send_message(
    chat_id: str,
    body: SendMessageRequestSchema,
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> StreamingResponse:
    chat, history, lock_token = await service.prepare_message_stream(
        user_id=user_id,
        chat_id=chat_id,
    )

    return StreamingResponse(
        service.stream_message_reply(
            chat=chat,
            history=history,
            content=body.content,
            lock_token=lock_token,
            images=[img.model_dump() for img in body.images] if body.images else None,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/{chat_id}/events")
async def stream_chat_events(
    chat_id: str,
    request: Request,
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> StreamingResponse:
    chat = await service.prepare_event_stream(user_id=user_id, chat_id=chat_id)

    return StreamingResponse(
        service.stream_query_events(
            chat=chat,
            is_disconnected=request.is_disconnected,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.post(
    "/{chat_id}/answer",
    status_code=status.HTTP_200_OK,
    response_model=GetChatAnswerResponseSchema,
)
async def submit_chat_answer(
    chat_id: str,
    body: SubmitChatAnswerRequestSchema,
    user_id: str = Depends(get_current_user),
    service: ChatModuleService = Depends(get_chat_service),
) -> GetChatAnswerResponseSchema:
    resolved_chat_id, resolved_question_id = await service.submit_query_answer(
        user_id=user_id,
        chat_id=chat_id,
        question_id=body.question_id,
        answer=body.answer,
    )

    return GetChatAnswerResponseSchema(
        status="delivered",
        chat_id=resolved_chat_id,
        question_id=resolved_question_id,
    )
