# Chat Server Project: Tokio Channels to Postgres

A revisit-friendly guide to the chat server project: understanding the LLM-written starter, rewriting it from scratch, then growing it into a portfolio piece with a React client and Postgres persistence.

Related files: `rust_learning_roadmap.md`, `rust_progress_tracker.md`

---

## 1. Goals

- Learn `mpsc`, `oneshot`, `broadcast`, and `watch` by using each for a real reason
- Hit the Tokio milestone: **build the chat server with graceful shutdown without a tutorial**
- Extend it with the skills the tracker lists as gaps: error handling, testing, `serde`, `tracing`, `axum`, `sqlx`
- End with a polished project: tests, README, architecture diagram, Docker setup

Rule: understanding the starter code is not the proof. Rewriting it from a blank `cargo new` is.

---

## 2. Architecture: the actor pattern

One task (`run_chat_server`) **owns all state** (user map, broadcast sender). Nobody else touches it. Everyone else sends it messages. That is why there is no `Arc<Mutex<...>>`.

| Channel     | Shape                                           | Used for                                    |
| ----------- | ----------------------------------------------- | ------------------------------------------- |
| `mpsc`      | many clients to one server                      | `Command`s (Join, Say, Leave, GetUserCount) |
| `oneshot`   | one reply, once                                 | the server answering a single command       |
| `broadcast` | one sender, every receiver gets every message   | chat messages                               |
| `watch`     | one sender, receivers see only the latest value | `Running` / `Shutdown` flag                 |

Picking a channel: ask "how many senders, how many receivers, and do receivers need every value or only the latest?"

### The request/response pattern (reuse it everywhere)

```rust
let (reply_tx, reply_rx) = oneshot::channel();            // make a private mailbox
cmd_tx.send(Command::GetUserCount { reply: reply_tx }).await?; // mail the request with the mailbox
let count = reply_rx.await?;                              // wait for the answer
```

Two `.await`s: the first waits for space in the mpsc queue, the second waits for the server to answer.

### Following one message end to end

Alice types `hi` -> `lines.next_line()` fires -> `client.say()` sends `Command::Say` over **mpsc** -> the actor receives it -> `chat_tx.send("alice: hi")` -> **broadcast** delivers a copy to every subscribed client task -> each task's `chat_rx.recv()` fires -> written to that socket.

### Notes on the starter code

- `let (chat_tx, _chat_rx)` keeps a _named_ receiver alive. Plain `_` would drop it immediately.
- The "joined" message is sent **before** `subscribe()`, so the joining user does not see their own join message. A broadcast receiver only sees messages sent after it subscribed.
- `let _ = reply.send(...)` ignores the error that occurs if the requester gave up waiting.
- In `select!`, `Some(cmd) = cmd_rx.recv()` disables that branch when the channel closes (`None`). `else => break` runs only when all branches are disabled.
- After `watch::changed()` you must read the value with `borrow()`.

---

## 3. Known flaws in the starter (study prompts)

1. **Users are never removed.** No `Leave`, so the count only goes up. A `HashSet` of names also merges duplicate usernames.
2. **`state_tx.clone()`** in `main`: `watch::Sender` is not `Clone`, so check whether it compiles. Give the Ctrl+C task its own handle by moving `state_tx` into it _after_ calling `subscribe()`.
3. **Shutdown is not truly graceful.** When main's loop breaks, `main` returns and the runtime kills spawned tasks, so clients may never see the goodbye. Make main wait (`JoinSet`, or `CancellationToken` plus waiting for tasks).
4. **`expect("server stopped")`** panics client tasks when the server is gone.
5. **The accept branch** has no handling for `Err` from `accept()`.
6. **Lagging:** broadcast capacity is 16. A slow client gets `Lagged(n)` instead of blocking everyone. Trigger it deliberately to see it.

---

## 4. Build plan

Build in layers and run after each one. Never write more than about 30 untested lines.

1. **Echo server.** TCP only, one task per connection, no channels.
2. **Add `broadcast`.** One shared `broadcast::Sender` cloned into each task, no actor yet. Test with two terminals using `nc 127.0.0.1 8080`. Teaches `select!` + `recv()` + `Lagged`.
3. **Add `watch` shutdown.** Ctrl+C flips the flag, clients exit cleanly.
4. **Introduce the actor.** Move the broadcast sender and user map into a server task, add `Command::Say` over `mpsc`.
5. **Add `oneshot`.** Add `GetUserCount`, then `Join` returning the receivers.
6. **Fix the flaws.** `Leave`, unique usernames (a `oneshot` reply of `Result<_, String>`), graceful shutdown that waits for client tasks.
7. **Error handling.** Replace `expect` and `let _ =` with a `thiserror` enum.
8. **Tests.** Drive the actor through its channels (no TCP needed), plus one integration test over a real TCP connection.
9. **`tracing`** instead of `println!`.
10. **`serde` JSON protocol**, then **axum + WebSocket**, then **React client**, then **Postgres** (sections 7 to 10).

---

## 5. Designing `Leave`

### Identity: username is the wrong key

Have the actor assign a **connection ID** (`u64` counter) on `Join` and return it in the reply. The actor holds `HashMap<ConnId, String>`. Clients send `Leave { id }` and `Say { id, text }`. Side benefit: a client cannot claim to be someone else, since the actor looks the name up itself.

### Who notices a disconnect?

| Approach                                                                        | Pros                   | Cons                                                                                  |
| ------------------------------------------------------------------------------- | ---------------------- | ------------------------------------------------------------------------------------- |
| Explicit `client.leave(id).await` after the loop                                | Simplest               | Skipped by early `return`, `abort()`, or panic, leaving a ghost user                  |
| Drop guard (struct holding ID + cloned `mpsc::Sender`, sends `Leave` in `Drop`) | Covers every exit path | `Drop` is sync, so use `try_send` (can fail if queue full) or `tokio::spawn` the send |
| Actor detects closure itself                                                    | Most robust            | Most complex                                                                          |

Suggested path: start with the explicit call, trigger the ghost-user bug on purpose with an early `return`, then fix it with the drop guard.

### Smaller decisions

- `Leave` needs no `oneshot` reply, and **do not `expect()` on the send**: during shutdown the actor may already be gone.
- `Leave` for an unknown ID is a no-op (the guard may send it twice).
- Broadcast `* alice left` after removing her, so she does not receive her own leave message.
- Half-open TCP connections never produce EOF. Fix with a read timeout or heartbeat (ping/pong for WebSockets).
- Keep join/leave events live-only. Do not store them in the messages table.

### Questions to answer

- If `Say` carries an ID not in the map (raced with `Leave`), drop it or error?
- With a bounded `mpsc` under a message flood, what happens to `Leave` if the queue is full? Does that change your view on `try_send`?

---

## 6. Typed JSON protocol (`serde`)

Plain text lines are not enough for a UI. Add typed messages before touching WebSockets. The broadcast channel then carries `ServerMessage` instead of `String`, and this layer is testable without any socket.

```rust
#[derive(Deserialize)]
#[serde(tag = "type")]
enum ClientMessage {
    Join { username: String },
    Say { text: String },
    ListUsers,
}

#[derive(Serialize, Clone)]
#[serde(tag = "type")]
enum ServerMessage {
    Chat { from: String, text: String },
    UserJoined { username: String },
    UserLeft { username: String },
    Error { message: String },
}
```

---

## 7. axum + WebSocket

The actor, `Command` enum, and channels do not care what is on the other end. Only the per-connection handler is transport-specific. Replace `handle_tcp_client` with `handle_ws_client` of the same shape: a `select!` loop bridging socket and channels.

Do the raw TCP version first so you know what axum is doing for you (it hides the accept loop and per-connection spawn).

### Why axum over bare `tokio-tungstenite`

- `GET /ws` route upgrades to a WebSocket (`axum::extract::ws`)
- `ChatClient` is already `Clone`, so it goes into axum `State`
- REST routes next to the WS route (`/users`, `/messages`)
- CORS via a `tower-http` layer
- Graceful shutdown via `with_graceful_shutdown`, connectable to your `watch` signal
- Can serve the built React app from the same server in production (no CORS)

### Things that will bite you

- WebSocket frames include `Text`, `Ping`, `Pong`, `Close`. Treat `Close` and stream end as a disconnect, or you leak users.
- Split the socket into sender and receiver (`futures::StreamExt::split`) so both work inside `select!`.
- Check cancellation safety of the futures you put in `select!`.
- CORS and the `Origin` header on the WS upgrade (React dev server runs on another port).
- Heartbeats: a periodic ping via `tokio::time::interval` inside the `select!` loop.

---

## 8. React client

Keep it intentionally small: username box, message list, input. The browser's native `WebSocket` API is enough.

- Create the socket in `useEffect`, close it in the cleanup function
- Decide what the UI does on disconnect (reconnect with backoff, or show a banner)
- Dedupe messages by `id` once history exists (section 9)
- Do not spend weeks on UI. A short screen recording of two browser windows chatting plus an architecture diagram impresses more than polish.

---

## 9. Persistence with Postgres and `sqlx`

Messages currently live only in memory. Add Postgres so history survives restarts. This also exercises `sqlx`.

### 9.1 Docker setup

Run Postgres in a disposable container:

```bash
docker run --name chat-pg -e POSTGRES_PASSWORD=dev -e POSTGRES_DB=chat \
  -p 5432:5432 -d postgres:16
```

Useful commands:

```bash
docker start chat-pg            # start the existing container
docker stop chat-pg
docker exec -it chat-pg psql -U postgres chat   # open psql, then \d messages
docker rm -f chat-pg            # delete it (data is lost unless you mounted a volume)
```

To keep data across container removal, add a named volume: `-v chat-pgdata:/var/lib/postgresql/data`.

Put the connection string in `.env` (loaded with `dotenvy`) and keep `.env` out of git:

```
DATABASE_URL=postgres://postgres:dev@localhost:5432/chat
```

### 9.2 Dependencies and tooling

```bash
cargo install sqlx-cli --no-default-features --features postgres,rustls
cargo add sqlx --features runtime-tokio,tls-rustls,postgres,chrono,migrate
cargo add chrono dotenvy
sqlx migrate add create_messages
```

Feature names have changed between `sqlx` versions, so check the current docs.

### 9.3 Starting schema

```sql
CREATE TABLE messages (
    id         BIGSERIAL PRIMARY KEY,
    username   TEXT        NOT NULL,
    text       TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

`BIGSERIAL` gives ordered IDs for keyset pagination. The `id` must come from the database, because it is your dedupe key for the history/live race. If you add rooms later, index `(room_id, id)` and check it with `EXPLAIN`.

### 9.4 Order of learning

1. **Connect and migrate.** Build a `PgPool` with `PgPoolOptions`, run `sqlx::migrate!().run(&pool)` at startup, confirm with `\d messages`.
2. **Insert and fetch in isolation.** Two plain functions, `insert_message(&PgPool, &str, &str) -> Result<Message>` and `recent_messages(&PgPool, limit) -> Result<Vec<Message>>`, using `query_as` and `#[derive(FromRow)]`. Use `INSERT ... RETURNING` to get `id` and `created_at` in one round trip.
3. **Test them** with `#[sqlx::test]` (fresh database per test) before the actor sees them.
4. **Wire into the actor.** `Say` inserts, then broadcasts the returned message.
5. **History on join.** Subscribe first, query second, dedupe by `id` on the client.
6. **Pagination route.** `GET /messages?before=<id>` using keyset pagination: `WHERE id < $1 ORDER BY id DESC LIMIT 50`. Faster and more stable than `OFFSET` while new messages arrive.
7. **Switch to compile-time checked queries** (`query!`, `query_as!`) once the runtime version works. They need `DATABASE_URL` or `cargo sqlx prepare` for offline mode (important for CI).

Keeping DB functions separate from the actor makes the DB layer testable alone and easy to move into a writer task later.

### 9.5 Where the DB write goes

| Option                                                                      | Pros                                         | Cons                                                                              |
| --------------------------------------------------------------------------- | -------------------------------------------- | --------------------------------------------------------------------------------- |
| 1. Insert inside the actor, then broadcast                                  | Simple, message stored before anyone sees it | A slow query stalls every command, including `Join` and `GetUserCount`            |
| 2. Broadcast first, persist on a separate writer task fed by its own `mpsc` | Actor stays fast, writer can batch inserts   | A crash can lose messages users already saw; must handle DB down and a full queue |
| 3. Clients write directly                                                   | None worth it                                | Breaks "actor owns everything", ordering problems                                 |

Plan: build option 1 first, then refactor to option 2 and write the trade-off in the README.

### 9.6 Pitfalls

- **History/live race:** query first then subscribe can miss messages; subscribe first then query can duplicate. Subscribe first, then query, and dedupe by `id`.
- **Messages need an `id` and `created_at`** so live and historical messages share one shape.
- **Pool:** `PgPool` is cheap to clone and safe to share. Never open a connection per message. Look up `max_connections` and `acquire_timeout`.
- **Errors:** make `sqlx::Error` a variant of your `thiserror` enum. Decide what a failed insert does to the sender (error message back, or retry).
- **Transactions:** if you add features like "create room and add owner", use `pool.begin()`.

### 9.7 Design questions to answer before wiring the actor

1. What should the sender see if the insert fails: an error message or a silent drop?
2. Should the broadcast carry the DB `Message` struct, or a separate `ServerMessage` built from it? (Think about columns the client should not see.)
3. How big should the pool be, and what happens when all connections are busy?
4. Should the actor `.await` the insert inline? What does that do to `GetUserCount` latency during a slow insert?

---

## 10. Finish: tests, docs, Docker for the whole app

- Unit tests for the actor through its channels
- `#[sqlx::test]` tests for the DB layer
- One integration test over a real connection
- `cargo fmt`, `cargo clippy`, and CI (GitHub Actions: fmt, clippy, test) with a Postgres service container
- `docker-compose.yml` running the app and Postgres together (later: a multi-stage Dockerfile for the Rust binary)
- README with: architecture diagram of the channel flow, the reason for each design choice, the option 1 vs option 2 persistence trade-off, and how to run everything

---

## 11. Self-check: what mastering this shows

- You understand the actor pattern and when it beats `Arc<Mutex<T>>`
- You use `select!` correctly, including cancellation of losing branches
- You understand backpressure: bounded `mpsc` makes senders wait, `broadcast` makes slow receivers lag
- You can bridge a byte stream and typed messages
- You can do request/response over channels with `oneshot`
- You can reason about task lifecycles, ownership, and shutdown
- With the extensions: error handling, testing, protocol design, observability, persistence, and the ability to explain trade-offs

The real proof: build a different small async service (a rate-limited scraper or a key-value store) without a guide, using the same patterns.

---

## 12. Order of work (checklist)

- [ ] Echo server
- [ ] Add `broadcast`
- [ ] Add `watch` shutdown
- [ ] Actor + `mpsc`
- [ ] `oneshot` (`GetUserCount`, `Join`)
- [ ] `Leave` with connection IDs (explicit call, then drop guard)
- [ ] Unique usernames, graceful shutdown waiting for tasks
- [ ] `thiserror` error enum
- [ ] Tests (actor, then TCP integration)
- [ ] `tracing`
- [ ] `serde` JSON protocol
- [ ] axum + `/ws`
- [ ] React client
- [ ] Postgres in Docker, migration, `sqlx` insert/fetch, `#[sqlx::test]`
- [ ] Persist in actor (option 1), history on join, `/messages` pagination
- [ ] Refactor to writer task (option 2), document the trade-off
- [ ] CI, docker-compose, README
