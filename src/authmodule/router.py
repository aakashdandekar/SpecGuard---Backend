from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.security import HTTPAuthorizationCredentials
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from src.authmodule.schema import (
    CreateAuthTokenRequestSchema,
    GetAuthMessageResponseSchema,
    GetAuthTokenResponseSchema,
    GetUserResponseSchema,
    LoginAuthRequestSchema,
    RegisterAuthRequestSchema,
    UpdateUserRequestSchema,
)
from src.authmodule.service import AuthModuleService
from src.utils.auth import (
    ACCESS_COOKIE_MAX_AGE,
    ACCESS_COOKIE_NAME,
    ACCESS_COOKIE_PATH,
    COOKIE_SAMESITE,
    COOKIE_SECURE,
    bearer_scheme,
    get_current_user,
)
from src.utils.database import get_db
from src.utils.redis import get_redis


router = APIRouter(prefix="/auth", tags=["Auth"])


def get_auth_service(
    db: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> AuthModuleService:
    return AuthModuleService(db=db, redis=redis)


@router.post(
    "/register",
    status_code=status.HTTP_201_CREATED,
    response_model=GetUserResponseSchema,
)
async def register(
    body: RegisterAuthRequestSchema,
    response: Response,
    service: AuthModuleService = Depends(get_auth_service),
) -> GetUserResponseSchema:
    user, access_token = await service.register(
        name=body.name,
        email=body.email,
        password=body.password,
    )

    response.set_cookie(
        key=ACCESS_COOKIE_NAME,
        value=access_token,
        httponly=True,
        secure=COOKIE_SECURE,
        samesite=COOKIE_SAMESITE,
        path=ACCESS_COOKIE_PATH,
        max_age=ACCESS_COOKIE_MAX_AGE,
    )

    return GetUserResponseSchema.model_validate(user)


@router.post(
    "/login",
    status_code=status.HTTP_200_OK,
    response_model=GetUserResponseSchema,
)
async def login(
    body: LoginAuthRequestSchema,
    response: Response,
    service: AuthModuleService = Depends(get_auth_service),
) -> GetUserResponseSchema:
    user, access_token = await service.login(email=body.email, password=body.password)

    response.set_cookie(
        key=ACCESS_COOKIE_NAME,
        value=access_token,
        httponly=True,
        secure=COOKIE_SECURE,
        samesite=COOKIE_SAMESITE,
        path=ACCESS_COOKIE_PATH,
        max_age=ACCESS_COOKIE_MAX_AGE,
    )

    return GetUserResponseSchema.model_validate(user)


@router.post(
    "/token",
    status_code=status.HTTP_200_OK,
    response_model=GetAuthTokenResponseSchema,
)
async def create_token(
    body: CreateAuthTokenRequestSchema,
    service: AuthModuleService = Depends(get_auth_service),
) -> GetAuthTokenResponseSchema:
    user, access_token = await service.login(email=body.email, password=body.password)

    return GetAuthTokenResponseSchema(
        access_token=access_token,
        user=GetUserResponseSchema.model_validate(user),
    )


@router.post(
    "/token/refresh",
    status_code=status.HTTP_200_OK,
    response_model=GetAuthTokenResponseSchema,
)
async def refresh_token(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    service: AuthModuleService = Depends(get_auth_service),
) -> GetAuthTokenResponseSchema:
    token = credentials.credentials if credentials is not None and credentials.scheme.lower() == "bearer" else None
    new_access_token = await service.refresh(token)

    return GetAuthTokenResponseSchema(access_token=new_access_token)


@router.post(
    "/refresh",
    status_code=status.HTTP_200_OK,
    response_model=GetAuthMessageResponseSchema,
)
async def refresh(
    request: Request,
    response: Response,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    service: AuthModuleService = Depends(get_auth_service),
) -> GetAuthMessageResponseSchema:
    token = request.cookies.get(ACCESS_COOKIE_NAME)

    if not token and credentials is not None and credentials.scheme.lower() == "bearer":
        token = credentials.credentials

    try:
        new_access_token = await service.refresh(token)
    except HTTPException as exc:
        err_response = Response()

        err_response.delete_cookie(
            key=ACCESS_COOKIE_NAME,
            path=ACCESS_COOKIE_PATH,
            httponly=True,
            secure=COOKIE_SECURE,
            samesite=COOKIE_SAMESITE,
        )

        raise HTTPException(
            status_code=exc.status_code,
            detail=exc.detail,
            headers={"Set-Cookie": err_response.headers["set-cookie"]},
        )

    response.set_cookie(
        key=ACCESS_COOKIE_NAME,
        value=new_access_token,
        httponly=True,
        secure=COOKIE_SECURE,
        samesite=COOKIE_SAMESITE,
        path=ACCESS_COOKIE_PATH,
        max_age=ACCESS_COOKIE_MAX_AGE,
    )

    return GetAuthMessageResponseSchema(message="Token refreshed successfully")


@router.post(
    "/logout",
    status_code=status.HTTP_200_OK,
    response_model=GetAuthMessageResponseSchema,
)
async def logout(
    request: Request,
    response: Response,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    service: AuthModuleService = Depends(get_auth_service),
) -> GetAuthMessageResponseSchema:
    token = request.cookies.get(ACCESS_COOKIE_NAME)

    if not token and credentials is not None and credentials.scheme.lower() == "bearer":
        token = credentials.credentials

    await service.logout(token)

    response.delete_cookie(
        key=ACCESS_COOKIE_NAME,
        path=ACCESS_COOKIE_PATH,
        httponly=True,
        secure=COOKIE_SECURE,
        samesite=COOKIE_SAMESITE,
    )

    return GetAuthMessageResponseSchema(message="Logged out successfully")


@router.get(
    "/me",
    status_code=status.HTTP_200_OK,
    response_model=GetUserResponseSchema,
)
async def get_me(
    user_id: str = Depends(get_current_user),
    service: AuthModuleService = Depends(get_auth_service),
) -> GetUserResponseSchema:
    user = await service.get_user(user_id)

    return GetUserResponseSchema.model_validate(user)


@router.patch(
    "/me",
    status_code=status.HTTP_200_OK,
    response_model=GetUserResponseSchema,
)
async def update_me(
    body: UpdateUserRequestSchema,
    response: Response,
    user_id: str = Depends(get_current_user),
    service: AuthModuleService = Depends(get_auth_service),
) -> GetUserResponseSchema:
    user, password_changed = await service.update_user(
        user_id=user_id,
        name=body.name,
        email=body.email,
        current_password=body.current_password,
        new_password=body.new_password,
    )

    if password_changed:
        response.delete_cookie(
            key=ACCESS_COOKIE_NAME,
            path=ACCESS_COOKIE_PATH,
            httponly=True,
            secure=COOKIE_SECURE,
            samesite=COOKIE_SAMESITE,
        )

    return GetUserResponseSchema.model_validate(user)


@router.delete(
    "/me",
    status_code=status.HTTP_200_OK,
    response_model=GetAuthMessageResponseSchema,
)
async def delete_me(
    response: Response,
    user_id: str = Depends(get_current_user),
    service: AuthModuleService = Depends(get_auth_service),
) -> GetAuthMessageResponseSchema:
    await service.delete_user(user_id)

    response.delete_cookie(
        key=ACCESS_COOKIE_NAME,
        path=ACCESS_COOKIE_PATH,
        httponly=True,
        secure=COOKIE_SECURE,
        samesite=COOKIE_SAMESITE,
    )

    return GetAuthMessageResponseSchema(message="User deleted successfully")
