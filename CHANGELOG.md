# Changelog

## 3.0.0

### Fixed
- Follow and unfollow emptied the whole feed.
- Pagination sorted by score but cut by timestamp, skipping posts.
- The demo had no celebrity, so the hybrid path never ran.
- Post text was rendered as raw HTML.

### Changed (why)
- State moved to SQLite so the outbox, indexes and keyset queries are real.
- Likes are one per user and need `user_id`; the cursor format changed.
- "O(1)" wording removed: ranking examines every candidate.

### Removed
- The `comments` field: there was never a way to create a comment.

### Added
- Post deletion, backfill, resumable batched fan-out, tests, benchmark, CI.
