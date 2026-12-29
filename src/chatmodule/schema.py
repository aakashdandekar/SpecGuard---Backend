import base64
import binascii
import io
import re
import uuid
from datetime import datetime
from typing import Literal

from PIL import Image, UnidentifiedImageError
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from src.utils.gemma import ALLOWED_MODELS


_GITHUB_REPO_URL_RE = re.compile(
    r"^(?:https?://)?(?:www\.)?github\.com/([A-Za-z0-9._-]+)/([A-Za-z0-9._-]+?)(?:\.git)?/?$",
    re.IGNORECASE,
)
_DATA_URL_PREFIX_RE = re.compile(r"^data:[^;]+;base64,", re.IGNORECASE)
MAX_IMAGE_BYTES = 4 * 1024 * 1024
MAX_IMAGES_PER_MESSAGE = 4


class CreateChatRequestSchema(BaseModel):
    title: str | None = None
    thinking_level: Literal["low", "medium", "high"] = "medium"
    model: str | None = None
    repo_url: str | None = None

    @field_validator("title")
    @classmethod
    def validate_title(cls, v: str | None) -> str | None:
        if v is None:
            return None

        title = v.strip()

        if not title or len(title) > 200:
            raise ValueError("Title must be between 1 and 200 characters")

        return title

    @field_validator("model")
    @classmethod
    def validate_model(cls, v: str | None) -> str | None:
        if v is None:
            return None

        model = v.strip()

        if model not in ALLOWED_MODELS:
            raise ValueError(f"Unsupported model. Choose from: {', '.join(ALLOWED_MODELS)}")

        return model

    @field_validator("repo_url")
    @classmethod
    def validate_repo_url(cls, v: str | None) -> str | None:
        if v is None:
            return None

        cleaned = v.strip()
        match = _GITHUB_REPO_URL_RE.match(cleaned)
        if not match:
            raise ValueError("repo_url must be a valid GitHub repository URL")

        normalized = f"https://github.com/{match.group(1)}/{match.group(2)}"
        if len(normalized) > 300:
            raise ValueError("repo_url must not exceed 300 characters")

        return normalized


class UpdateChatRequestSchema(BaseModel):
    title: str | None = None
    thinking_level: Literal["low", "medium", "high"] | None = None
    model: str | None = None
    repo_url: str | None = None

    @field_validator("title")
    @classmethod
    def validate_title(cls, v: str | None) -> str | None:
        if v is None:
            return None

        title = v.strip()

        if not title or len(title) > 200:
            raise ValueError("Title must be between 1 and 200 characters")

        return title

    @field_validator("model")
    @classmethod
    def validate_model(cls, v: str | None) -> str | None:
        if v is None:
            return None

        model = v.strip()

        if model not in ALLOWED_MODELS:
            raise ValueError(f"Unsupported model. Choose from: {', '.join(ALLOWED_MODELS)}")

        return model

    @field_validator("repo_url")
    @classmethod
    def validate_repo_url(cls, v: str | None) -> str | None:
        if v is None:
            return None

        cleaned = v.strip()
        match = _GITHUB_REPO_URL_RE.match(cleaned)
        if not match:
            raise ValueError("repo_url must be a valid GitHub repository URL")

        normalized = f"https://github.com/{match.group(1)}/{match.group(2)}"
        if len(normalized) > 300:
            raise ValueError("repo_url must not exceed 300 characters")

        return normalized

    @model_validator(mode="after")
    def validate_update_fields(self) -> "UpdateChatRequestSchema":
        if (
            self.title is None
            and self.thinking_level is None
            and self.model is None
            and self.repo_url is None
        ):
            raise ValueError("At least one of title, thinking_level, model, or repo_url must be provided")

        return self


class ChatImageAttachmentSchema(BaseModel):
    name: str = Field(default="image", min_length=1, max_length=255)
    mime_type: Literal["image/png", "image/jpeg", "image/webp", "image/gif"]
    data_base64: str = Field(..., min_length=1)

    @field_validator("name")
    @classmethod
    def validate_name(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("Image name must not be blank")
        return cleaned

    @field_validator("data_base64")
    @classmethod
    def validate_data_base64(cls, v: str) -> str:
        cleaned = _DATA_URL_PREFIX_RE.sub("", v.strip())
        if not cleaned:
            raise ValueError("Image data must not be empty")

        try:
            raw_bytes = base64.b64decode(cleaned, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise ValueError("Invalid base64 image data") from exc

        if not (1 <= len(raw_bytes) <= MAX_IMAGE_BYTES):
            raise ValueError(f"Image size must be between 1 byte and {MAX_IMAGE_BYTES} bytes")

        try:
            with Image.open(io.BytesIO(raw_bytes)) as img:
                img.verify()
        except (UnidentifiedImageError, OSError, ValueError) as exc:
            raise ValueError("Uploaded file is not a valid image") from exc

        return cleaned


class SendMessageRequestSchema(BaseModel):
    content: str = ""
    images: list[ChatImageAttachmentSchema] = Field(default_factory=list, max_length=MAX_IMAGES_PER_MESSAGE)

    @field_validator("content")
    @classmethod
    def validate_content(cls, v: str) -> str:
        content = v.strip()

        if len(content) > 32000:
            raise ValueError("Message content must not exceed 32000 characters")

        return content

    @model_validator(mode="after")
    def validate_content_or_images(self) -> "SendMessageRequestSchema":
        if not self.content and not self.images:
            raise ValueError("Message content or at least one image must be provided")

        return self


class GetChatMessageResponseSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    chat_id: uuid.UUID
    role: str
    content: str
    created_at: datetime


class GetChatResponseSchema(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    user_id: uuid.UUID
    title: str
    thinking_level: str
    model: str
    repo_url: str | None = None
    created_at: datetime
    updated_at: datetime
    messages: list[GetChatMessageResponseSchema] | None = None


class FilterChatResponseSchema(BaseModel):
    items: list[GetChatResponseSchema]
    total: int
    limit: int
    offset: int


class DeleteChatResponseSchema(BaseModel):
    message: str


class SubmitChatAnswerRequestSchema(BaseModel):
    question_id: str = Field(..., min_length=1, max_length=100)
    answer: str = Field(..., min_length=1, max_length=10000)

    @field_validator("question_id", "answer")
    @classmethod
    def strip_non_empty(cls, value: str) -> str:
        cleaned = value.strip()

        if not cleaned:
            raise ValueError("Field must not be blank")

        return cleaned


class GetChatAnswerResponseSchema(BaseModel):
    status: str
    chat_id: uuid.UUID
    question_id: str


class GetChatQuotasResponseSchema(BaseModel):
    low: dict[str, int]
    medium: dict[str, int]
    high: dict[str, int]
