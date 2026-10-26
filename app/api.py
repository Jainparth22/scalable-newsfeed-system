import asyncio
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .feed import BadCursor, FeedService, NotFound

log = logging.getLogger("newsfeed")


@dataclass
class Settings:
    db_path: str = field(default_factory=lambda: os.getenv("DB_PATH", "newsfeed.db"))
    celebrity_threshold: int = field(
        default_factory=lambda: int(os.getenv("CELEBRITY_THRESHOLD", "5")))
    batch_size: int = field(default_factory=lambda: int(os.getenv("FANOUT_BATCH_SIZE", "1000")))
    run_worker: bool = True
    seed: bool = field(default_factory=lambda: os.getenv("SEED_DEMO", "true").lower() == "true")


USER_ID = r"^[A-Za-z0-9_.-]{1,32}$"


class CreateUserReq(BaseModel):
    user_id: str = Field(pattern=USER_ID)
    name: str = Field(min_length=1, max_length=64)


class FollowReq(BaseModel):
    follower_id: str
    target_id: str


class CreatePostReq(BaseModel):
    user_id: str
    text: str = Field(min_length=1, max_length=500)


class LikeReq(BaseModel):
    user_id: str


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    feed = FeedService(settings.db_path, settings.celebrity_threshold, settings.batch_size)

    async def worker():
        while True:
            try:
                if not await asyncio.to_thread(feed.fanout_step):
                    await asyncio.sleep(0.05)
            except Exception:
                log.exception("fan-out failed; the outbox row remains and will be retried")
                await asyncio.sleep(1)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        feed.init(settings.seed)
        task = asyncio.create_task(worker()) if settings.run_worker else None
        yield
        if task:
            task.cancel()

    app = FastAPI(title="News Feed", version="3.0.0", lifespan=lifespan)
    app.state.feed = feed

    @app.exception_handler(NotFound)
    def not_found(_: Request, exc: NotFound):
        return JSONResponse({"detail": str(exc)}, status_code=404)

    @app.exception_handler(BadCursor)
    def bad_cursor(_: Request, exc: BadCursor):
        return JSONResponse({"detail": str(exc)}, status_code=400)

    @app.exception_handler(sqlite3.OperationalError)
    def busy(_: Request, exc: sqlite3.OperationalError):
        log.error("database error: %s", exc)
        return JSONResponse({"detail": "database unavailable, retry"}, status_code=503)

    @app.post("/api/users")
    def create_user(req: CreateUserReq):
        if not feed.create_user(req.user_id, req.name):
            raise HTTPException(400, "User already exists")
        return {"user_id": req.user_id, "name": req.name}

    @app.get("/api/users")
    def list_users():
        return feed.users()

    @app.post("/api/follow")
    def follow(req: FollowReq):
        if req.follower_id == req.target_id:
            raise HTTPException(400, "Cannot follow yourself")
        return {"followed": True, "target": req.target_id,
                **feed.follow(req.follower_id, req.target_id)}

    @app.post("/api/unfollow")
    def unfollow(req: FollowReq):
        feed.unfollow(req.follower_id, req.target_id)
        return {"unfollowed": True}

    @app.post("/api/posts")
    def create_post(req: CreatePostReq):
        post = feed.create_post(req.user_id, req.text)
        label = "read (celebrity)" if post["fanout_strategy"] == "read" else "write (async)"
        return {**post, "followers_to_notify": post.pop("followers"), "fanout_strategy": label}

    @app.delete("/api/posts/{post_id}")
    def delete_post(post_id: str, user_id: str):
        if not feed.delete_post(post_id, user_id):
            raise HTTPException(404, "post not found or not yours")
        return {"deleted": True}

    @app.post("/api/posts/{post_id}/like")
    def like(post_id: str, req: LikeReq):
        return {"post_id": post_id, "likes": feed.like(post_id, req.user_id)}

    @app.get("/api/feed/{user_id}")
    def get_feed(user_id: str, strategy: Literal["hybrid", "write", "read"] = "hybrid",
                 cursor: Optional[str] = None, limit: int = Query(10, ge=1, le=50)):
        return feed.feed(user_id, strategy, cursor, limit)

    @app.get("/api/health")
    def health():
        return {"status": "ok", "project": "News Feed",
                "fanout_processed": feed.fanout_processed}

    @app.get("/api/ready")
    def ready():
        return {"status": "ready", "fanout_pending": feed.pending()}

    app.mount("/", StaticFiles(directory="static", html=True), name="static")
    return app
