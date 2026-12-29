import asyncio
import uuid

import bcrypt
from fastapi import HTTPException, status
from jose import ExpiredSignatureError, JWTError, jwt
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.authmodule.model import AuthModel
from src.utils.auth import (
    ALGORITHM,
    REFRESH_TOKEN_EXPIRE_DAYS,
    SECRET_KEY,
    create_access_token,
    create_refresh_token,
)


_REFRESH_TTL_SECONDS = REFRESH_TOKEN_EXPIRE_DAYS * 86400
_REFRESH_GRACE_SECONDS = 10
_DUMMY_PASSWORD_HASH = bcrypt.hashpw(b"dummy-password-for-timing", bcrypt.gensalt())


class AuthModuleService:
    def __init__(self, db: AsyncSession | None, redis: Redis | None) -> None:
        if not db or not redis:
            raise ValueError("Dependencies not provided in AuthModuleService")

        self.db: AsyncSession = db
        self.redis: Redis = redis

    async def get_user_by_email(self, email: str) -> AuthModel | None:
        normalized_email = email.strip().lower()

        result = await self.db.execute(
            select(AuthModel).where(AuthModel.email == normalized_email)
        )

        return result.scalar_one_or_none()

    async def get_user(self, user_id: str | uuid.UUID) -> AuthModel:
        try:
            parsed_id = user_id if isinstance(user_id, uuid.UUID) else uuid.UUID(str(user_id))
        except ValueError:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")

        result = await self.db.execute(
            select(AuthModel).where(AuthModel.id == parsed_id)
        )
        user = result.scalar_one_or_none()

        if user is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")

        return user

    async def create_user(
        self,
        name: str,
        email: str,
        password: str,
        *,
        commit: bool = True,
    ) -> AuthModel:
        if len(password.encode("utf-8")) > 72:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Password must not exceed 72 UTF-8 bytes",
            )

        cleaned_name = name.strip()
        normalized_email = email.strip().lower()

        if await self.get_user_by_email(normalized_email) is not None:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email already registered")

        hashed = await asyncio.to_thread(
            lambda: bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")
        )

        user = AuthModel(name=cleaned_name, email=normalized_email, password=hashed)
        self.db.add(user)

        try:
            if commit:
                await self.db.commit()
                await self.db.refresh(user)
            else:
                await self.db.flush()
        except IntegrityError as exc:
            await self.db.rollback()

            if getattr(exc.orig, "pgcode", None) == "23505":
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email already registered")

            raise

        return user

    async def update_user(
        self,
        user_id: str | uuid.UUID,
        name: str | None = None,
        email: str | None = None,
        current_password: str | None = None,
        new_password: str | None = None,
    ) -> tuple[AuthModel, bool]:
        user = await self.get_user(user_id)
        password_changed = False

        if name is not None:
            user.name = name.strip()

        if email is not None:
            normalized_email = email.strip().lower()

            if normalized_email != user.email:
                if await self.get_user_by_email(normalized_email) is not None:
                    raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email already registered")

                user.email = normalized_email

        if new_password is not None:
            if len(new_password.encode("utf-8")) > 72:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Password must not exceed 72 UTF-8 bytes",
                )

            try:
                is_valid = await asyncio.to_thread(
                    bcrypt.checkpw,
                    (current_password or "").encode("utf-8"),
                    user.password.encode("utf-8"),
                )
            except ValueError:
                is_valid = False

            if not is_valid:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Current password is incorrect",
                )

            user.password = await asyncio.to_thread(
                lambda: bcrypt.hashpw(new_password.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")
            )
            password_changed = True

        try:
            await self.db.commit()
        except IntegrityError as exc:
            await self.db.rollback()

            if getattr(exc.orig, "pgcode", None) == "23505":
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email already registered")

            raise

        await self.db.refresh(user)

        if password_changed:
            sids = await self.redis.smembers(f"user_sessions:{user.id}")

            keys = [f"user_sessions:{user.id}"]

            for sid in sids:
                keys.append(f"refresh:{user.id}:{sid}")
                keys.append(f"refresh_grace:{user.id}:{sid}")

            await self.redis.delete(*keys)

        return user, password_changed

    async def delete_user(self, user_id: str | uuid.UUID) -> None:
        user = await self.get_user(user_id)

        await self.db.delete(user)
        await self.db.commit()

        sids = await self.redis.smembers(f"user_sessions:{user.id}")

        keys = [f"user_sessions:{user.id}"]

        for sid in sids:
            keys.append(f"refresh:{user.id}:{sid}")
            keys.append(f"refresh_grace:{user.id}:{sid}")

        await self.redis.delete(*keys)

    async def register(self, name: str, email: str, password: str) -> tuple[AuthModel, str]:
        user = await self.create_user(name=name, email=email, password=password, commit=False)

        sid = str(uuid.uuid4())
        access_token = create_access_token(user.id, sid=sid)
        refresh_token = create_refresh_token(user.id, sid=sid)

        try:
            await self.redis.set(f"refresh:{user.id}:{sid}", refresh_token, ex=_REFRESH_TTL_SECONDS)
            await self.redis.sadd(f"user_sessions:{user.id}", sid)
            await self.redis.expire(f"user_sessions:{user.id}", _REFRESH_TTL_SECONDS)
        except Exception:
            await self.db.rollback()
            raise

        try:
            await self.db.commit()
            await self.db.refresh(user)
        except Exception:
            await self.db.rollback()
            await self.redis.delete(f"refresh:{user.id}:{sid}")
            await self.redis.srem(f"user_sessions:{user.id}", sid)
            raise

        return user, access_token

    async def login(self, email: str, password: str) -> tuple[AuthModel, str]:
        user = await self.get_user_by_email(email)
        target_hash = user.password.encode("utf-8") if user is not None else _DUMMY_PASSWORD_HASH

        try:
            is_valid = await asyncio.to_thread(
                bcrypt.checkpw,
                password.encode("utf-8"),
                target_hash,
            )
        except ValueError:
            is_valid = False

        if not is_valid or user is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"code": "INVALID_CREDENTIALS", "message": "Invalid email or password"},
            )

        sid = str(uuid.uuid4())
        access_token = create_access_token(user.id, sid=sid)
        refresh_token = create_refresh_token(user.id, sid=sid)

        await self.redis.set(f"refresh:{user.id}:{sid}", refresh_token, ex=_REFRESH_TTL_SECONDS)
        await self.redis.sadd(f"user_sessions:{user.id}", sid)
        await self.redis.expire(f"user_sessions:{user.id}", _REFRESH_TTL_SECONDS)

        return user, access_token

    async def refresh(self, access_token: str | None) -> str:
        if not access_token:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"code": "TOKEN_MISSING", "message": "Access token is missing"},
            )

        invalid_access_error = HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "TOKEN_INVALID", "message": "Invalid access token"},
        )

        try:
            access_payload = jwt.decode(
                access_token,
                SECRET_KEY,
                algorithms=[ALGORITHM],
                options={"verify_exp": False},
            )
        except JWTError:
            raise invalid_access_error

        user_id = access_payload.get("sub")
        sid = access_payload.get("sid")

        if (
            access_payload.get("type") != "access"
            or not isinstance(user_id, str)
            or not user_id
            or not isinstance(sid, str)
            or not sid
        ):
            raise invalid_access_error

        stored_refresh = await self.redis.get(f"refresh:{user_id}:{sid}")

        if not stored_refresh:
            grace_token = await self.redis.get(f"refresh_grace:{user_id}:{sid}")

            if grace_token:
                return grace_token

            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"code": "REFRESH_TOKEN_REVOKED", "message": "Session has been revoked or already rotated"},
            )

        try:
            refresh_payload = jwt.decode(stored_refresh, SECRET_KEY, algorithms=[ALGORITHM])
        except ExpiredSignatureError:
            await self.redis.delete(f"refresh:{user_id}:{sid}")
            await self.redis.srem(f"user_sessions:{user_id}", sid)

            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"code": "REFRESH_TOKEN_EXPIRED", "message": "Refresh token has expired"},
            )
        except JWTError:
            await self.redis.delete(f"refresh:{user_id}:{sid}")
            await self.redis.srem(f"user_sessions:{user_id}", sid)

            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"code": "REFRESH_TOKEN_INVALID", "message": "Invalid refresh token"},
            )

        refresh_user_id = refresh_payload.get("sub")
        refresh_sid = refresh_payload.get("sid")

        if (
            refresh_payload.get("type") != "refresh"
            or refresh_user_id != user_id
            or refresh_sid != sid
        ):
            await self.redis.delete(f"refresh:{user_id}:{sid}")
            await self.redis.srem(f"user_sessions:{user_id}", sid)

            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"code": "REFRESH_TOKEN_INVALID", "message": "Invalid refresh token"},
            )

        try:
            await self.get_user(user_id)
        except HTTPException as exc:
            if exc.status_code == status.HTTP_404_NOT_FOUND:
                await self.redis.delete(f"refresh:{user_id}:{sid}")
                await self.redis.srem(f"user_sessions:{user_id}", sid)

                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail={"code": "USER_NOT_FOUND", "message": "User no longer exists"},
                )
            raise

        consumed = await self.redis.getdel(f"refresh:{user_id}:{sid}")

        if not consumed:
            grace_token = await self.redis.get(f"refresh_grace:{user_id}:{sid}")

            if grace_token:
                return grace_token

            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail={"code": "REFRESH_TOKEN_REVOKED", "message": "Session has been revoked or already rotated"},
            )

        await self.redis.srem(f"user_sessions:{user_id}", sid)

        new_sid = str(uuid.uuid4())
        new_access_token = create_access_token(user_id, sid=new_sid)
        new_refresh_token = create_refresh_token(user_id, sid=new_sid)

        await self.redis.set(f"refresh:{user_id}:{new_sid}", new_refresh_token, ex=_REFRESH_TTL_SECONDS)
        await self.redis.sadd(f"user_sessions:{user_id}", new_sid)
        await self.redis.expire(f"user_sessions:{user_id}", _REFRESH_TTL_SECONDS)
        await self.redis.set(f"refresh_grace:{user_id}:{sid}", new_access_token, ex=_REFRESH_GRACE_SECONDS)

        return new_access_token

    async def logout(self, access_token: str | None) -> None:
        if not access_token:
            return

        try:
            payload = jwt.decode(
                access_token,
                SECRET_KEY,
                algorithms=[ALGORITHM],
                options={"verify_exp": False},
            )
        except JWTError:
            return

        user_id = payload.get("sub")
        sid = payload.get("sid")

        if (
            payload.get("type") != "access"
            or not isinstance(user_id, str)
            or not user_id
            or not isinstance(sid, str)
            or not sid
        ):
            return

        await self.redis.delete(f"refresh:{user_id}:{sid}", f"refresh_grace:{user_id}:{sid}")
        await self.redis.srem(f"user_sessions:{user_id}", sid)
