use std::thread;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;

async fn handle_client(mut stream: tokio::net::TcpStream) {
    let thread_id = thread::current().id();
    println!("New connection on thread: {:?}...", thread_id);

    let mut reader = BufReader::new(stream);
    let mut lines = String::new();

    loop {
        lines.clear();
        match reader.read_line(&mut lines).await {
            Ok(0) => {
                //0 bytes read, meaning client close connection
                println!("Connection closed.");
                break;
            }
            Ok(n) => {
                // some bytes read, interpret it
                print!("{:?}: {}", thread_id, &lines);
                continue;
            }
            Err(e) => {
                println!("Error: {e}");
                break;
            }
        }
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
    println!("Server listening on: 127.0.0.1:8080");

    loop {
        let (stream, socket_addr) = listener.accept().await.unwrap();
        println!("Accepted connection from {socket_addr}");

        tokio::spawn(handle_client(stream));
    }
}
