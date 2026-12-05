// use std::thread;
// use tokio::io::{AsyncBufReadExt, BufReader, AsyncWriteExt};
// use tokio::net::TcpListener;

// async fn handle_client(stream: tokio::net::TcpStream, socket_addr: std::net::SocketAddr) {
//     println!("New connection on thread: {:?}...", thread::current().id());

//     let (read_half, mut write_half) = stream.into_split();

//     let mut reader = BufReader::new(read_half);
//     let mut lines = String::new();

//     loop {
//         lines.clear();
//         match reader.read_line(&mut lines).await {
//             Ok(0) => {
//                 //0 bytes read, meaning client close connection
//                 println!("Connection closed.");
//                 break;
//             }
//             Ok(n) => {
//                 // some bytes read, interpret it
//                 print!("{:?}: {}", socket_addr,  &lines);

//                 // Write back the exact bytes received
//                 write_half.write_all(lines.as_bytes()).await.unwrap();
//                 write_half.flush().await.unwrap();
//                 continue;
//             }
//             Err(e) => {
//                 println!("Error: {e}");
//                 break;
//             }
//         }
//     }
// }

// #[tokio::main(flavor = "multi_thread")]
// async fn main() {
//     let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
//     println!("Server listening on: 127.0.0.1:8080");

//     loop {
//         let (stream, socket_addr) = listener.accept().await.unwrap();
//         println!("Accepted connection from {socket_addr}");

//         tokio::spawn(handle_client(stream, socket_addr));
//     }
// }
