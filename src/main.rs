use tokio::net::TcpListener;
use tokio::sync::broadcast;
use chat_server::handle_client;

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
    println!("Server listening on: 127.0.0.1:8080");

    let (snd, _) = broadcast::channel::<String>(15);

    loop {
        let (stream, socket_addr) = listener.accept().await.unwrap();
        println!("Accepted connection from {socket_addr}");

        tokio::spawn(handle_client(stream, socket_addr, snd.clone()));
    }
}
