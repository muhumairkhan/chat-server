# Chat Server

A multi-client TCP chat server built with Tokio. One task (the actor) owns all chat state, and every client talks to it through channels, so there is no `Arc<Mutex<...>>` anywhere.

I built it from scratch, one layer at a time, to learn how Tokio's four channel types fit together.

## Features

- Many clients connect at once, one async task per connection
- Pick a username when you join
- Messages are broadcast to everyone in the room
- Join announcements for users already in the room
- `/count` shows how many users have joined (answered only to the asker)
- Ctrl+C shuts the server down and tells connected clients

## Architecture

```
 client task --mpsc: Command--> chat server actor --broadcast: chat lines--> all client tasks
      ^                              |
      +-------oneshot: reply---------+

 Ctrl+C (main) --watch: ServerState--> actor, client tasks, accept loop
```

| Channel     | Shape                                       | Used for                               |
| ----------- | ------------------------------------------- | -------------------------------------- |
| `mpsc`      | many clients to one actor                   | `Command`s (`Say`, `Count`, `Join`)    |
| `oneshot`   | one reply, once                             | the actor answering `Count` and `Join` |
| `broadcast` | one sender, every client gets every message | chat lines                             |
| `watch`     | one writer, latest value only               | `Running` / `ShutDown` flag            |

### How a message travels

1. A client task reads a line from its socket with `next_line()`.
2. It calls `ChatClient::say`, which puts `Command::Say` on the `mpsc` queue.
3. The actor receives the command and sends the line on the `broadcast` channel.
4. Every client task's `recv()` fires and writes the line to its own socket.

### How joining works

1. The client asks for a username, then calls `ChatClient::join`.
2. The actor records the user, announces the join, subscribes a new `broadcast` receiver, and clones its `watch` receiver.
3. Both receivers come back to the client over a `oneshot` reply.

The actor owns the `broadcast` sender and the user list. `main` holds neither: it only wires the channels together and accepts connections.

## Project layout

```
src/
 ├─ main.rs   wiring: bind, create channels, spawn the actor, accept loop, Ctrl+C
 └─ lib.rs    ServerState, Command, ChatClient, run_chat_server (actor), handle_client
```

## Running it

```bash
cargo run
```

Connect from one or more other terminals:

```bash
nc 127.0.0.1 8080
```

Type a username, then start chatting. Type `/count` to see how many users have joined. Press Ctrl+C in the server terminal to shut down.

## Design notes

- **Actor pattern:** one task owns the state, everyone else sends it messages. Commands are handled one at a time, in arrival order.
- **`ChatClient`:** a small cloneable handle that wraps the `mpsc` sender. It is where the request/response pattern lives, so connection code never touches raw channels.
- **Cancel safety:** `select!` drops the losing branch, so the client loop uses `lines.next_line()` (cancel safe) instead of `read_line`, which could discard half a line.
- **Backpressure:** the command queue is bounded, so senders wait when the actor falls behind. A slow `broadcast` receiver gets `Lagged(n)` instead of blocking everyone.
- **Join ordering:** the actor announces a join before subscribing the new client, so the joiner does not see their own announcement.

## Progress

- [x] Echo server, one task per connection
- [x] `broadcast` chat between clients
- [x] `watch` shutdown with Ctrl+C
- [x] Actor with `mpsc` commands
- [x] `oneshot` replies: `/count` and `Join`
- [x] Split into `main.rs` and `lib.rs`
