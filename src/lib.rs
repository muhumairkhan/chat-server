use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::select;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::{self, Sender};
use tokio::sync::{mpsc, watch};

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum ServerState {
    Running,
    ShutDown,
}

#[derive(Clone, PartialEq, Debug)]
pub enum Command {
    Say { text: String },
}

#[derive(Debug)]
pub struct ChatClient {
    pub cmd_tx: mpsc::Sender<Command>,
}

impl ChatClient {
    async fn say(&self, text: String) {
        self.cmd_tx.send(Command::Say { text }).await.unwrap();
    }
}

pub async fn run_chat_server(
    mut cmd_rcv: mpsc::Receiver<Command>,
    chat_tx: broadcast::Sender<String>,
    mut watch_rcv: watch::Receiver<ServerState>,
) {
    loop {
        tokio::select! {
            // listen to commands sent by clients
            res1 = cmd_rcv.recv() => {
                match res1 {
                    Some(cmd) => {
                        // handle command
                        match cmd {
                            Command::Say { text } => {
                                // send chat msg to all other client subscribers
                                // of broadcast channel
                                chat_tx.send(format!("{text}\n")).unwrap();
                            }
                        }
                    }

                    None => {
                        // no command received
                    }
                }
            }

            // listent for ctrl + c to close connection
            res2 = watch_rcv.changed() => {
                match res2 {
                    Ok(()) => {
                        if *watch_rcv.borrow_and_update() == ServerState::ShutDown {
                            println!("Chat server shutdown");
                            break;
                        }
                    }
                    // sender dropped: nobody can signal anymore, so leave
                    Err(_) => break,
                }
            }
        }
    }
}

pub async fn handle_client(
    stream: TcpStream,
    socket_addr: SocketAddr,
    sender: Sender<String>,
    mut watch_rcv: watch::Receiver<ServerState>,
    client: ChatClient,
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
                        // msg will be sent by actor when prompted by command
                        // sender.send(format!("{socket_addr}: {msg}\n")).unwrap();

                        // send Say command defined via mpsc Sender
                        // defined inside ChatClient struct
                        // will be received by actor (cmd_rcv)
                        client.say(format!("{socket_addr}: {msg}\n")).await;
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
