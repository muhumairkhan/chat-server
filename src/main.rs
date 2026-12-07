use chat_server::{ServerState, handle_client};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch};

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
    let (watch_tx, watch_rcv) = watch::channel(ServerState::Running);
    println!("Server listening on: 127.0.0.1:8080");

    let (snd, _) = broadcast::channel::<String>(15);


                

    loop {
        tokio::select! {

            res1 = listener.accept() => {
                let (stream, socket_addr) = res1.unwrap();
                println!("Accepted connection from {socket_addr}");

                let watch_rcv2 = watch_rcv.clone();
                tokio::spawn(handle_client(stream, socket_addr, snd.clone(), watch_rcv2));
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
}


// ISSUE: goodbye reaches only one client on Ctrl+C.
// CAUSE: after `watch_tx.send(...)`, `main` breaks and returns, so the runtime
//        shuts down and cancels all spawned client tasks, some before they write.
// CONFIRM: add `sleep(1s)` before returning from main (diagnosis only, not a fix).
// FIX: keep tasks in a `JoinSet` (`set.spawn(handle_client(..))`), then after the
//      loop wait for them, with a timeout so one stuck client can't hang shutdown:
//      `timeout(Duration::from_secs(5), async { while set.join_next().await.is_some() {} }).await`