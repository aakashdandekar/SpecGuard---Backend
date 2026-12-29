import re
import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, field_validator, model_validator


_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class RegisterAuthRequestSchema(BaseModel):
    name: str
    email: str
    password: str

    @field_validator("name")
    @classmethod
    def validate_name(cls, v: str) -> str:
        name = v.strip()

        if not name or len(name) > 100:
            raise ValueError("Name must be between 1 and 100 characters")

        return name

    @field_validator("email")
    @classmethod
    def validate_email(cls, v: str) -> str:
        email = v.strip().lower()

        if not email or len(email) > 100 or not _EMAIL_RE.match(email):
            raise ValueError("Invalid email address")

        return email

    @field_validator("password")
    @classmethod
    def validate_password(cls, v: str) -> str:
        if len(v) < 8:
            raise ValueError("Password must be at least 8 character(s)")

        if len(v.encode("utf-8")) > 72:
            raise ValueError("Password must not exceed 72 UTF-8 bytes")

        return v


class LoginAuthRequestSchema(BaseModel):
    email: str
    password: str

    @field_validator("email")
    @classmethod
    def validate_email(cls, v: str) -> str:
        email = v.strip().lower()

        if not email or len(email) > 100 or not _EMAIL_RE.match(email):
            raise ValueError("Invalid email address")

        return email

    @field_validator("password")
    @classmethod
    def validate_password(cls, v: str) -> str:
        if len(v) < 1:
            raise ValueError("Password must be at least 1 character(s)")

        if len(v.encode("utf-8")) > 72:
            raise ValueError("Password must not exceed 72 UTF-8 bytes")

        return v


class CreateAuthTokenRequestSchema(BaseModel):
    email: str
    password: str

    @field_validator("email")
    @classmethod
    def validate_email(cls, v: str) -> str:
        email = v.strip().lower()

        if not email or len(email) > 100 or not _EMAIL_RE.match(email):
            raise ValueError("Invalid email address")

        return email

    @field_validator("password")
    @classmethod
    def validate_password(cls, v: str) -> str:
        if len(v) < 1:
            raise ValueError("Password must be at least 1 character(s)")

        if len(v.encode("utf-8")) > 72:
            raise ValueError("Password must not exceed 72 UTF-8 bytes")

        return v


class UpdateUserRequestSchema(BaseModel):
    name: str | None = None
    email: str | None = None
    current_password: str | None = None
    new_password: str | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, v: str | None) -> str | None:
        if v is None:
            return None

        name = v.strip()

        if not name or len(name) > 100:
            raise ValueError("Name must be between 1 and 100 characters")

        return name

    @field_validator("email")
    @classmethod
    def validate_email(cls, v: str | None) -> str | None:
        if v is None:
            return None

        email = v.strip().lower()

        if not email or len(email) > 100 or not _EMAIL_RE.match(email):
            raise ValueError("Invalid email address")

        return email

    @field_validator("new_password")
    @classmethod
    def validate_new_password(cls, v: str | None) -> str | None:
        if v is None:
            return None

        if len(v) < 8:
            raise ValueError("Password must be at least 8 character(s)")

        if len(v.encode("utf-8")) > 72:
            raise ValueError("Password must not exceed 72 UTF-8 bytes")

        return v

    @model_validator(mode="after")
    def validate_update_fields(self) -> "UpdateUserRequestSchema":
        if self.name is None and self.email is None and self.new_password is None:
            raise ValueError("At least one of name, email, or new_password must be provided")

        if self.new_password is not None and not self.current_password:
            raise ValueError("current_password is required when changing password")

        return self


class GetUserResponseSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    email: str
    created_at: datetime
    updated_at: datetime


class GetAuthMessageResponseSchema(BaseModel):
    message: str


class GetAuthTokenResponseSchema(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: GetUserResponseSchema | None = None
