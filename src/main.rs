use chat_server::{ChatClient, Command, ServerState, handle_client, run_chat_server};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinSet;

const IP_ADDR: &str = "127.0.0.1:8080";

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let listener = TcpListener::bind(IP_ADDR).await.unwrap();

    // watch channel for checking ctrl+c
    let (watch_tx, watch_rcv) = watch::channel(ServerState::Running);

    // broadcast channel for clients to send and receive msgs (receiver is subscribed to chat_tx)
    let (chat_tx, _) = broadcast::channel::<String>(15);

    // mpsc channel for multple producer (clients) to send cmds to single consumer (actor)
    let (cmd_tx, cmd_rx) = mpsc::channel::<Command>(15);

    //spawn chat server for listening to commands
    let actor = tokio::spawn(run_chat_server(cmd_rx, chat_tx, watch_rcv));

    let mut clients = JoinSet::new();

    println!("Server listening on: {IP_ADDR}");
    loop {
        tokio::select! {

            res1 = listener.accept() => {
                let (stream, socket_addr) = res1.unwrap();
                println!("Accepted connection from {socket_addr}");

                let client = ChatClient { cmd_tx: cmd_tx.clone()};

                //let set = tokio::join!::new();

                
                clients.spawn(handle_client(stream, client));
            }

            res2 = tokio::signal::ctrl_c() => {
                res2.unwrap();

                watch_tx.send(ServerState::ShutDown).unwrap();
                println!("Server shutting down..");
                //allow all clients to receive msg
                tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
                break;
            }

        }
    } 

    // stop accepting ew connections, get refused instead of queued
    drop(listener);

    // wait for every client task to finish, but never longer than 5 seconds
    let drained = tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
        while clients.join_next().await.is_some() {}
    })
    .await;

    if drained.is_err() {
        println!("Timed out, aborting {} client)", clients.len());
        clients.abort_all();
    }

    // clients are done, so now wait for the actor to finish
    let _ = actor.await;
}

// // // ISSUE: goodbye reaches only one client on Ctrl+C.
// // // CAUSE: after `watch_tx.send(...)`, `main` breaks and returns, so the runtime
// // //        shuts down and cancels all spawned client tasks, some before they write.
// // // CONFIRM: add `sleep(1s)` before returning from main (diagnosis only, not a fix).
// // // FIX: keep tasks in a `JoinSet` (`set.spawn(handle_client(..))`), then after the
// // //      loop wait for them, with a timeout so one stuck client can't hang shutdown:
// // //      `timeout(Duration::from_secs(5), async { while set.join_next().await.is_some() {} }).await`
