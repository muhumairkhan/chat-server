use std::net::SocketAddr;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

async fn handle_client(stream: TcpStream, socket_addr: SocketAddr) {
    println!(
        "New connection on thread: {:?}...",
        std::thread::current().id()
    );

    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();

    loop {
        match read_client(&mut reader, &mut line, socket_addr).await {
            Ok(Some(())) => {
                if let Err(e) = write_client(&mut write_half, &line).await {
                    println!("Write error: {e}");
                    break;
                }
            }
            Ok(None) => break, // Client closed connection (0 bytes)
            Err(e) => {
                println!("Read error: {e}");
                break;
            }
        }
    }
}

async fn read_client(
    reader: &mut BufReader<OwnedReadHalf>,
    line: &mut String,
    socket_addr: SocketAddr,
) -> std::io::Result<Option<()>> {
    line.clear();
    match reader.read_line(line).await? {
        0 => {
            println!("Connection closed.");
            Ok(None)
        }
        _ => {
            print!("{:?}: {}", socket_addr, line);
            Ok(Some(()))
        }
    }
}

async fn write_client(write_half: &mut OwnedWriteHalf, data: &str) -> std::io::Result<()> {
    write_half.write_all(data.as_bytes()).await?;
    write_half.flush().await?;
    Ok(())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
    println!("Server listening on: 127.0.0.1:8080");

    loop {
        let (stream, socket_addr) = listener.accept().await.unwrap();
        println!("Accepted connection from {socket_addr}");

        tokio::spawn(handle_client(stream, socket_addr));
    }
}
