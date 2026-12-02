# Chat Server Build Guide: Step by Step

I'm building the chat server from scratch, in layers, and running it after each one so I never write more than about 30 lines untested. Each step below has a goal, what to build, what it teaches, and checks that tell me it works. Every line is written by me.

## Overview

1. **Echo server:** TCP only, one task per connection (no channels).
2. **Add `broadcast`:** one global `broadcast::Sender` cloned into each task, no server actor yet. Test with two terminals using `nc 127.0.0.1 8080`. Teaches `select!` + `recv()` + `Lagged`.
3. **Add `watch` shutdown:** Ctrl+C flips the flag, and clients exit cleanly.
4. **Introduce the actor:** move the broadcast sender and a user list into a server task, and add `Command::Say` over `mpsc`.
5. **Add `oneshot`:** add `GetUserCount`, then `Join` returning the receivers.
6. **Harden it:** add `Leave`, reject duplicate usernames (a `oneshot` reply of `Result<_, String>`), and make shutdown wait for the client tasks.

---

## Step 1: Echo server

**Goal:** accept many clients at once and send each one's lines straight back to them.

**What to build**

- Bind a `TcpListener`, then loop on `accept()`.
- For each connection, `tokio::spawn` a task. Inside it, split the socket (`into_split()`), wrap the reader in `BufReader` and call `.lines()`, then loop on `next_line()` and `write_all` the line back with a `\n`.
- Decide what each outcome of `next_line()` means: `Ok(Some(line))`, `Ok(None)` (client closed), and `Err(_)`.

**What it teaches:** one task per connection, why the accept loop never blocks on a slow client, and how EOF shows up in async I/O.

**Checks**

- [ ] Two `nc 127.0.0.1 8080` terminals each get their own echoes, independently.
- [ ] Closing one client doesn't affect the other, and the server doesn't panic.
- [ ] Typing a very long line, or sending without a trailing newline, behaves the way you expect.

**Experiment:** run with `#[tokio::main(flavor = "current_thread")]` and put a `std::thread::sleep(5s)` in the handler. Every client freezes. That's the "blocking code stalls the worker" lesson from Step 7 of the Tokio roadmap, learned the cheap way.

---

## Step 2: Add `broadcast`

**Goal:** a message from one client reaches all clients. No usernames or actor yet.

**What to build**

- Create one `broadcast::channel` in `main`. Clone the `Sender` into each task, and have each task call `tx.subscribe()` for its own `Receiver`.
- In the client task, use `select!` with two branches: the user typed a line, so `tx.send(...)`; or `rx.recv()` returned a message, so write it to the socket.
- Handle all three `recv()` outcomes: `Ok(msg)`, `Err(Lagged(n))`, and `Err(Closed)`.

**What it teaches:** `select!` with two futures, the one-sender-many-receivers shape, and what "slow receiver" means in practice.

**Things to decide and notice**

- `send` returns an `Err` when there are no receivers. Decide whether to ignore it.
- The sender hears its own message back. Fine for now.
- Both `lines.next_line()` and `rx.recv()` are documented as cancel safe. Look that up in the docs, because it's why they're safe inside `select!` in a loop.

**Checks**

- [ ] Three terminals: a message from any one shows up in all three.
- [ ] A client that joins later doesn't see old messages.

**Experiment:** set the capacity to 2, suspend one `nc` with Ctrl+Z, flood messages from another, then resume. You should see `Lagged`. Make the client print how many messages it skipped.

---

## Step 3: Add `watch` shutdown

**Goal:** Ctrl+C tells everything to stop, and clients leave with a goodbye.

**What to build**

- A `ServerState` enum and a `watch::channel`.
- A task that waits for `tokio::signal::ctrl_c()` and then sends `Shutdown`.
- A third `select!` branch in each client task for `state_rx.changed()`. On `Shutdown`, write a goodbye and break.
- The same branch in `main`'s accept loop.

**What it teaches:** the "latest value only" shape, why `changed()` must be followed by `borrow()`, and how a shutdown signal reaches many tasks.

**Things to get right**

- `watch::Sender` isn't `Clone`. Subscribe first, then move the sender into the Ctrl+C task.
- `changed()` returns `Err` if the sender is dropped. Decide what your loop does with that.
- Don't hold a `borrow()` guard across an `.await`.

**Checks**

- [ ] Ctrl+C makes each client see the goodbye line and disconnect.
- [ ] You can answer: what happens to a client that connects _after_ the shutdown flag is set?

**Experiment:** after `break` in `main`, the process exits. Does every client reliably get the goodbye? Run it several times. This is the problem you solve in step 6, so write down what you see.

---

## Step 4: Introduce the actor

**Goal:** one task owns the broadcast sender, and clients talk to it through `mpsc` instead of sending to the broadcast directly.

**What to build**

- A `Command` enum, starting with only `Say { text }`.
- A `run_chat_server` task with a `select!` loop over `cmd_rx.recv()` and the watch signal. On `Say`, it calls `chat_tx.send(...)`.
- A small `ChatClient` struct wrapping `cmd_tx` with a `say()` method, so client tasks never touch channels directly.

**A temporary scaffold:** clients still need a `broadcast::Receiver`, but there is no `Join` yet. Let `main` keep a clone of the broadcast `Sender` just to call `subscribe()` for each new connection. You'll delete that in step 5.

**What it teaches:** state owned by a single task, a bounded `mpsc` giving backpressure, and why the actor loop ends when all `cmd_tx` clones are dropped (`recv()` returns `None`).

**Checks**

- [ ] Behavior is identical to step 2 from the outside.
- [ ] You can explain who owns what: which task holds `chat_tx`, and who holds `cmd_tx`.

**Experiment:** shrink the `mpsc` capacity to 1 and add a `sleep` inside the actor's `Say` handler. Send fast from a client and watch `say().await` stall. That stalling is backpressure.

---

## Step 5: Add `oneshot`

**Goal:** commands that need an answer, and a real `Join`.

**What to build (in this order)**

1. `GetUserCount { reply: oneshot::Sender<usize> }`. It's the simplest request/response: create the channel, send the command with `reply_tx`, `.await` the `reply_rx`. Expose it in the client as a `/users` line.
2. `Join { username, reply }`, where the reply carries `(broadcast::Receiver<String>, watch::Receiver<ServerState>)`. Now the actor does the `subscribe()`, and you can remove the step 4 scaffold from `main`.
3. Store usernames in the actor (a `HashSet` or `HashMap` for now).

**What it teaches:** the return-address pattern, and the two `.await`s (queue space, then the answer).

**Decisions to make**

- Announce "x joined" before or after `subscribe()`? The order decides whether the joiner sees their own announcement.
- What should the client do if `reply_rx.await` returns `Err`? That means the actor dropped the sender without answering.

**Experiments**

- In the actor, skip `reply.send(...)` for one command. What does the client see?
- Drop the `reply_rx` before the actor replies. Does `reply.send()` return `Err`? That's why the actor uses `let _ =`.

**Checks**

- [ ] `/users` is correct with several clients connected.
- [ ] `main` no longer holds any broadcast sender.

---

## Step 6: Harden it

Do these as separate small commits, each with its own test.

### 6a. `Leave` with connection IDs

- The actor assigns a `u64` on `Join` and returns it in the reply. Store `HashMap<ConnId, String>`.
- `Say` and `Leave` carry the ID instead of the username.
- `Leave` for an unknown ID is a no-op, and its send doesn't `expect`.
- Start with an explicit `leave()` call after the client loop, then add an early `return` to create the ghost-user bug on purpose, then fix it with a drop guard.

### 6b. Reject duplicate usernames

- Change the `Join` reply to `Result<(...), String>`. The client task prints the error and closes the connection.
- Question: should the check be case-insensitive?

### 6c. Shutdown that waits

- Put client tasks in a `JoinSet` and, after the accept loop breaks, `while set.join_next().await.is_some() {}`.
- Wrap that wait in `tokio::time::timeout` so one stuck client can't hang shutdown forever.
- Decide how the accept loop and the `JoinSet` interact: you can't borrow the set mutably in two `select!` branches at once.

### 6d. Smaller cleanups

- Handle `accept()` errors (log and continue).
- Replace `expect("server stopped")` with a returned `Result`.

**Checks**

- [ ] `/users` goes back down after a client disconnects, including when the connection drops abruptly.
- [ ] Two clients with the same name: the second is refused.
- [ ] Ctrl+C with three connected clients: all three reliably print the goodbye, and the process exits only after they finish.

---

## How to know you're done

- You built it with only the docs open, and each layer ran before the next one was added.
- You can draw the channel diagram from memory and say _why_ each channel type was chosen.
- Your notes list the bugs you hit on purpose (lag, ghost user, lost goodbye) and how you solved each.
