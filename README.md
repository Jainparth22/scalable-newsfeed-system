# Newsfeed System

A study of feed fan-out: push, pull and hybrid over one dataset, with a transactional outbox for delivery and snapshot-stable pagination. FastAPI and SQLite, one machine.

## Design

```mermaid
flowchart LR
    P[POST /api/posts] -->|one transaction| DB[(posts + outbox)]
    DB --> W[fan-out worker, batches] --> F[(feed_items)]
    G[GET /api/feed] --> F
    G -->|celebrity posts| DB
    F --> R[rank, then keyset page]
    DB --> R
```

- **Strategy per post.** Authors with at least `CELEBRITY_THRESHOLD` followers (5 in the demo) are not fanned out; their posts are merged at read time. The choice is stored on the post, so crossing the threshold loses nothing.
- **Transactional outbox.** The post and the delivery job commit together. Delivery and progress commit together, so the worker resumes after a crash.
- **Follow changes.** Following backfills up to 50 recent posts; unfollowing removes that author's posts.
- **Ranking.** `0.7 * recency + 0.3 * min(0.1 * likes, 1)`, over the newest 500 candidates.
- **Pagination.** The cursor holds `(as_of, score, post_id)`. Scores are computed as of the first page, so new posts and likes cannot reorder later pages.

`?strategy=write|read|hybrid` shows each path. `write` alone deliberately omits celebrity posts.

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --port 8004
```

Dashboard: http://localhost:8004. The demo data has one celebrity (`eve`).

## API

`GET|POST /api/users`, `POST /api/follow`, `/api/unfollow`, `POST /api/posts`, `DELETE /api/posts/{id}?user_id=`, `POST /api/posts/{id}/like`, `GET /api/feed/{user_id}?strategy=&cursor=&limit=`, `GET /api/health`, `/api/ready` (shows pending fan-out).

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

15 tests: delivery by the worker, celebrity merge, threshold transitions, resume after a partial batch, rollback and retry, backfill and removal, deletion, ranking, complete and stable pagination under churn, concurrency and restart.

## Local measurement

`python -m bench.bench`, 2026-11-27, Windows 11, Python 3.14, SQLite on local disk, medians of 5:

| Publish with push to | time | | Feed load, following | precomputed | merge on read |
|---|---|---|---|---|---|
| 10 followers | 11.4 ms | | 10 | 2.2 ms | 2.1 ms |
| 1,000 followers | 21.5 ms | | 100 | 3.5 ms | 4.0 ms |
| 10,000 followers | 124.0 ms | | 1,000 | 4.1 ms | 5.3 ms |

Write cost grows with follower count. At these sizes, with an indexed local database, merge-on-read is only slightly slower: this setup is too small to show why large systems precompute feeds.

## Limitations

- One process and one SQLite file. Nothing is sharded or distributed.
- No authentication: `user_id` is trusted.
- Only the newest 500 candidates are ranked, and ranking happens in the application on every request.
- `feed_items` is never trimmed.
- Follows or unfollows made while paging can change later pages.
