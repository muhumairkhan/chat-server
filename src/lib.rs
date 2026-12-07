use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::broadcast::Sender;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::watch;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum ServerState {
    Running,
    ShutDown,
}

pub async fn handle_client(
    stream: TcpStream,
    socket_addr: SocketAddr,
    sender: Sender<String>,
    mut watch_rcv: watch::Receiver<ServerState>,
) -> Result<(), ()> {
    println!(
        "New connection on thread: {:?}...",
        std::thread::current().id()
    );

    let mut subscriber = sender.subscribe();

    let (read_half, mut write_half) = stream.into_split();
    let mut line = BufReader::new(read_half).lines();

    loop {
        // tokio select:
        tokio::select! {
            // either read msg from user -> and send that msg to channel

            // replaced BufReader::new().read_line() with next_line so that
            // select doesnt cut incoming msg in half when subscriber sees new msg
            res1 =  line.next_line() => {
                match res1 {
                    Ok(Some(msg)) => {
                        sender.send(format!("{socket_addr}: {msg}\n")).unwrap();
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
                        continue;
                    },
                    Err(RecvError::Closed) => {
                        println!("Channel closed.");
                        break;
                    }
                }
            }

            // listent for ctrl + c to close connection
            res3 = watch_rcv.changed() => {
                match res3 {
                    Ok(()) => {
                        if *watch_rcv.borrow_and_update() == ServerState::ShutDown {
                            let _ = write_client(&mut write_half, "Server shutdown\n").await;
                            break;
                        }
                    }
                    // sender dropped: nobody can signal anymore, so leave
                    Err(_) => break, 
                }
            }
        }
    }

    Ok(())
}

async fn write_client(write_half: &mut OwnedWriteHalf, data: &str) -> std::io::Result<()> {
    write_half.write_all(data.as_bytes()).await?;
    write_half.flush().await?;
    Ok(())
}
