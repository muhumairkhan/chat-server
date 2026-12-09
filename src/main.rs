use chat_server::{ChatClient, Command, ServerState, handle_client, run_chat_server};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, watch};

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
    tokio::spawn(run_chat_server(cmd_rx, chat_tx.clone(), watch_rcv.clone()));

    println!("Server listening on: {IP_ADDR}");
    loop {
        tokio::select! {

            res1 = listener.accept() => {
                let (stream, socket_addr) = res1.unwrap();
                println!("Accepted connection from {socket_addr}");

                let watch_rcv2 = watch_rcv.clone();
                let client = ChatClient { cmd_tx: cmd_tx.clone()};

                tokio::spawn(handle_client(stream, socket_addr, chat_tx.clone(), watch_rcv2, client));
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

// // // ISSUE: goodbye reaches only one client on Ctrl+C.
// // // CAUSE: after `watch_tx.send(...)`, `main` breaks and returns, so the runtime
// // //        shuts down and cancels all spawned client tasks, some before they write.
// // // CONFIRM: add `sleep(1s)` before returning from main (diagnosis only, not a fix).
// // // FIX: keep tasks in a `JoinSet` (`set.spawn(handle_client(..))`), then after the
// // //      loop wait for them, with a timeout so one stuck client can't hang shutdown:
// // //      `timeout(Duration::from_secs(5), async { while set.join_next().await.is_some() {} }).await`

// use tokio::sync::{broadcast, mpsc, oneshot};

// struct Command<'a> {
//     reply: oneshot::Sender<&'a str>,
// }

// #[tokio::main(flavor = "multi_thread")]
// async fn main() {
//     let (chat_tx, mut chat_rx) = mpsc::channel::<Command>(15);
//     let (oneshot_tx, oneshot_rx) = oneshot::channel::<&str>();

//     tokio::spawn(async move {
//         let mut i = 0;
//         loop {
//             //chat_tx.send(value)
//             if i > 5 {
//                 chat_tx.send(Command { reply: oneshot_tx }).await.unwrap();
//                 break;
//             }
//             i +=1;
//         }
//     });

//     tokio::spawn(async move {
//         //let a = chat_rx.recv().await;
//         match chat_rx.recv().await {
//             Some(cmd) => {
//                 cmd.reply.send("Ok").unwrap();
//             }
//             None => {
//                 println!("Nothing to see.");
//             }
//         }
//     });

//     let a = oneshot_rx.await.unwrap();
//     println!("Msg from oneshot: {a}");
// }
