use std::net::SocketAddr;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio::sync::broadcast::{self, Sender};

async fn handle_client(stream: TcpStream, socket_addr: SocketAddr, sender: Sender<String>) {
    println!(
        "New connection on thread: {:?}...",
        std::thread::current().id()
    );

    let mut subscriber = sender.subscribe();

    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();

    loop {
        // tokio select:
        tokio::select! {
            // either read msg from user -> and send that msg to channel
            res1 =  read_client_msg(&mut reader, &mut line, socket_addr) => {
                match res1 {
                    Ok(Some(())) => {
                        sender.send(line.clone()).unwrap();
                    }
                    Ok(None) => break, // Client closed connection (0 bytes)
                    Err(e) => {
                        println!("Read error: {e}");
                        break;
                    }
                }
            }

            // or user receives msg via subscriber to main channel
            // Do not `.await` here; `tokio::select!` expects an unpolled `Future`, not its resolved output.
            res2 =  subscriber.recv() => {
                match res2 {
                    Ok(msg) => {
                        //println!("New msg: {msg}");
                        if let Err(e) = write_client(&mut write_half, &msg).await {
                            println!("Write error: {e}");
                            break;
                        }
                    },
                    Err(RecvError::Lagged(num)) => {
                        println!("Receiver lagged by: {num}");
                    },
                    Err(RecvError::Closed) => {
                        println!("Connection closed.");
                    }
                }
            }
        }
    }
}

async fn read_client_msg(
    reader: &mut BufReader<OwnedReadHalf>,
    line: &mut String,
    socket_addr: SocketAddr,
) -> std::io::Result<Option<()>> {
    line.clear();

    // BUG: `read_line` isn't cancel safe. If `recv()` wins the `select!`, the read
    // is dropped mid-line and `line.clear()` discards the partial data.
    // Repro: (printf 'hel'; sleep 5; printf 'lo\n') | nc 127.0.0.1 8080
    //        then send a message from another client during the pause -> "lo", not "hello".
    // Fix: use `lines.next_line()` (cancel safe) instead.

match reader.read_line(line).await? {
        0 => {
            println!("Connection closed.");
            Ok(None)
        }
        _ => Ok(Some(())),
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

    let (snd, mut rcv) = broadcast::channel::<String>(15);

    loop {
        let (stream, socket_addr) = listener.accept().await.unwrap();
        println!("Accepted connection from {socket_addr}");

        tokio::spawn(handle_client(stream, socket_addr, snd.clone()));
    }
}


// TODO:

// BUG: `read_line` isn't cancel safe. If `recv()` wins the `select!`, the read is
//      dropped mid-line and `line.clear()` discards the partial data.
//      Repro: (printf 'hel'; sleep 5; printf 'lo\n') | nc 127.0.0.1 8080
//      then message from another client during the pause -> "lo", not "hello".
//      Fix: `lines.next_line()` (cancel safe); re-add '\n' when writing.
// BUG: `RecvError::Closed` doesn't break -> would busy-loop. Add `break`.
// NOTE: `send(...).unwrap()` will fail once no receiver exists (step 4); use `let _ =`.
// NOTE: no sender label; prefix with `socket_addr` to see who spoke.
// CLEANUP: unused imports (AsyncBufRead, TryRecvError), `mut rcv`, unused `socket_addr` arg.