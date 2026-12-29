# SpecGuard Server

FastAPI backend for **SpecGuard** — an interactive GitHub Pull Request security and bug review assistant powered by Google DeepMind **Gemma 4**, **PostgreSQL** (async SQLAlchemy + `asyncpg`), and **Redis**.

---

## Features

- **Dual Authentication**:
  - **Web Client**: `HttpOnly` JWT cookies (`access_token`) with `Origin`/`Sec-Fetch-Site` CSRF protection and Redis-backed refresh token rotation (with a 10-second concurrent-refresh grace window).
  - **Chrome Extension**: Stateless Bearer JWT endpoints (`POST /auth/token`, `POST /auth/token/refresh`) for `Authorization: Bearer <token>` requests without cookie CSRF friction.
- **Repo-Scoped PR Review Chats**:
  - Multi-turn streaming SSE responses (`POST /chats/{chat_id}/messages`) with structured JSON `BugReport` output (`CRITICAL`, `HIGH`, `MEDIUM`, `LOW`, `INFO`).
  - Supports **Gemma 4 26B A4B** (`gemma-4-26b-a4b-it`) and **Gemma 4 31B** (`gemma-4-31b-it`) with configurable `low` / `medium` / `high` thinking effort.
  - Multimodal image attachments (up to 4 images per message; `PNG`, `JPEG`, `WEBP`, `GIF`, max 4 MB each, verified with Pillow).
- **Live User Interruption (`query_user`)**:
  - Gemma can pause mid-review to ask focused, free-text clarifying questions via Redis Pub/Sub + `BLPOP` (`GET /chats/{chat_id}/events` SSE + `POST /chats/{chat_id}/answer`).
  - Automatically cleans up pending prompts and wakes blocked worker threads if a client disconnects or aborts.
- **Prompt-Injection Defense**:
  - `injection_alert` persists the full conversation transcript, `user_id`, and UTC timestamp into PostgreSQL (`injection_alerts`).
- **Rate Limiting, Concurrency & Effort Budget**:
  - Per-user sliding window rate limit (`20` requests / `60s`), per-chat Redis lock (`320s` TTL), and a shared 24-hour Thinking Effort budget (`70` points: `low=7`, `medium=10`, `high=14`) with automatic refunds on model errors or aborted turns.

---

## Agentic Tools (`src/utils/tools.py`)

| Tool | Purpose |
| :--- | :--- |
| `query_user(question)` | Publishes a `user_query` SSE event and blocks on Redis `BLPOP` until the user replies or times out (`QUERY_USER_TIMEOUT_SECONDS`, default `300`s). |
| `google_search(query, num_results=5)` | Searches the public web without external API keys (DuckDuckGo HTML with Bing Search RSS fallback). |
| `injection_alert(reason, suspicious_content="")` | Logs detected prompt-injection attempts with full chat history, `user_id`, and timestamp to PostgreSQL `injection_alerts`. |
| `fetch_github_pr(repo, pr_number)` | Fetches GitHub PR metadata and changed file patches (bounded diff budget, optional `GITHUB_TOKEN`). |
| `fetch_github_file(repo, path, ref="HEAD")` | Fetches file contents or directory listings from GitHub at a branch, tag, or commit SHA (with path-traversal protection). |

---

## API Reference

### Health
| Method | Path | Auth | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | No | Checks PostgreSQL (`SELECT 1`) and Redis (`PING`). |

### Auth (`/auth`)
| Method | Path | Auth | Description |
| :--- | :--- | :--- | :--- |
| `POST` | `/auth/register` | No | Registers a user and sets `access_token` `HttpOnly` cookie. |
| `POST` | `/auth/login` | No | Authenticates a user and sets `access_token` `HttpOnly` cookie. |
| `POST` | `/auth/token` | No | Returns `{ access_token, token_type, user }` for Bearer clients (Chrome extension). |
| `POST` | `/auth/token/refresh` | Bearer | Rotates an expired Bearer token and returns `{ access_token, token_type }`. |
| `POST` | `/auth/refresh` | Cookie / Bearer | Rotates session token and updates `access_token` cookie. |
| `POST` | `/auth/logout` | Cookie / Bearer | Revokes the current session in Redis and clears cookie. |
| `GET` | `/auth/me` | Cookie / Bearer | Returns the authenticated user's profile. |
| `PATCH` | `/auth/me` | Cookie / Bearer | Updates name, email, or password (revokes all sessions on password change). |
| `DELETE` | `/auth/me` | Cookie / Bearer | Permanently deletes user account and revokes all Redis sessions. |

### Chats & Interruptions (`/chats`)
| Method | Path | Auth | Description |
| :--- | :--- | :--- | :--- |
| `POST` | `/chats` | Cookie / Bearer | Creates a chat (`title`, `thinking_level`, `model`, optional `repo_url`). |
| `GET` | `/chats` | Cookie / Bearer | Lists the user's chats (`limit`, `offset`). |
| `GET` | `/chats/quotas` | Cookie / Bearer | Returns remaining Thinking Effort quotas (`low`, `medium`, `high`). |
| `POST` | `/chats/quotas/reset` | Cookie / Bearer | Resets the user's Thinking Effort budget in Redis. |
| `GET` | `/chats/{chat_id}` | Cookie / Bearer | Returns chat metadata and paginated messages (`message_limit`, `message_offset`). |
| `PATCH` | `/chats/{chat_id}` | Cookie / Bearer | Updates `title`, `thinking_level`, `model`, or `repo_url`. |
| `DELETE` | `/chats/{chat_id}` | Cookie / Bearer | Deletes a chat (`409 CHAT_BUSY` if a stream is active). |
| `POST` | `/chats/{chat_id}/messages` | Cookie / Bearer | Streams Gemma 4 response via SSE (`chunk`, `done`, `error`). Accepts `content` and optional `images`. |
| `GET` | `/chats/{chat_id}/events` | Cookie / Bearer | SSE stream for `user_query` and `user_query_timeout` interruption events (with reconnect replay). |
| `POST` | `/chats/{chat_id}/answer` | Cookie / Bearer | Submits the user's free-text reply to unblock `query_user`. |

---

## Database Schema

Tables are created automatically at startup (`main.py` lifespan) under a PostgreSQL advisory lock, with idempotent `ALTER TABLE` upgrades for `chats.model` and `chats.repo_url`:

- **`users`**: `id` (`UUID`), `name`, `email` (unique), `password` (bcrypt), `created_at`, `updated_at`
- **`chats`**: `id` (`UUID`), `user_id` (FK -> `users.id` cascade), `title`, `thinking_level`, `model`, `repo_url`, `created_at`, `updated_at`
- **`chat_messages`**: `id` (`UUID`), `chat_id` (FK -> `chats.id` cascade), `role` (`user` / `model`), `content`, `created_at`
- **`injection_alerts`**: `id` (`UUID`), `user_id` (`UUID`, no cascade so audit logs survive account deletion), `chat_history` (`JSONB`), `timestamp`

---

## Environment Variables

Copy `.env.example` to `.env` and configure:

| Variable | Required | Default / Example | Description |
| :--- | :--- | :--- | :--- |
| `SECRET_KEY` | Yes | `your-secret-key` | JWT signing secret (`HS256`). |
| `DATABASE_URL` | Yes | `postgresql+asyncpg://postgres:postgres@db:5432/specguard` | Async PostgreSQL connection string. |
| `REDIS_URL` | Yes | `redis://redis:6379/0` | Redis connection string. |
| `GEMMA_API_KEY` | Yes | `...` | Google Gemini API key for Gemma 4. |
| `GITHUB_TOKEN` | No | `""` | Optional GitHub PAT for higher API rate limits / private repos in `fetch_github_*`. |
| `COOKIE_SECURE` | No | `false` | Set `true` in HTTPS production (required if `COOKIE_SAMESITE=none`). |
| `COOKIE_SAMESITE` | No | `lax` | One of `lax`, `strict`, `none`. |
| `CORS_ORIGINS` | No | `http://localhost:3000,http://localhost:5173` | Comma-separated allowed origins. |
| `QUERY_USER_TIMEOUT_SECONDS` | No | `300` | Max seconds `query_user` waits for a user reply. |

---

## Quick Start

### Docker Compose (Recommended)
```bash
cp .env.example .env
# Fill in SECRET_KEY, DATABASE_URL, REDIS_URL, and GEMMA_API_KEY in .env
docker compose up --build
```
The API will be available at `http://localhost:5050` (docs at `http://localhost:5050/docs`).

### Local Development
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn main:app --host 0.0.0.0 --port 5050 --reload
```

---

## Running Tests

The unit test suite runs completely offline using mocked PostgreSQL, Redis, HTTP, and Gemma streams:

```bash
python -m unittest discover -s tests -v
```

---

## Project Structure

```text
server/
├── main.py                     # FastAPI app, lifespan DDL, CSRF & CORS middleware, /health
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── pyproject.toml
├── src/
│   ├── authmodule/             # Registration, login, JWT cookies, Bearer tokens, profile CRUD
│   ├── chatmodule/             # Repo-scoped chats, SSE streaming, multimodal images, quotas, /events, /answer
│   └── utils/
│       ├── auth.py             # JWT creation/verification & get_current_user dependency
│       ├── database.py         # Async SQLAlchemy engine, Base, get_db
│       ├── gemma.py            # Gemma 4 client, ALLOWED_MODELS, SYSTEM_INSTRUCTION, BugReport schema
│       ├── redis.py            # Async Redis client & get_redis
│       └── tools.py            # query_user, google_search, injection_alert, fetch_github_pr, fetch_github_file
└── tests/
    ├── test_auth.py
    ├── test_chat.py
    └── test_tools.py
```

---

## License

See [LICENSE](LICENSE).
