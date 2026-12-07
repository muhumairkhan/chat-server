use chat_server::{ServerState, handle_client};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch};

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
    let (watch_tx, mut watch_rcv) = watch::channel(ServerState::Running);
    println!("Server listening on: 127.0.0.1:8080");

    let (snd, _) = broadcast::channel::<String>(15);

    loop {
        tokio::select! {

            res1 = listener.accept() => {
                let (stream, socket_addr) = res1.unwrap();
                println!("Accepted connection from {socket_addr}");

                let mut watch_rcv2 = watch_rcv.clone();
                tokio::spawn(handle_client(stream, socket_addr, snd.clone(), watch_rcv2));
            }

            res2 = tokio::signal::ctrl_c() => {
                res2.unwrap();

                watch_tx.send(ServerState::ShutDown).unwrap();
                println!("Server shutting down..");
                break;
            }

        }
    }
}
