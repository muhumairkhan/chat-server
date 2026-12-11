use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::{self, Sender};
use tokio::sync::{mpsc, oneshot, watch};

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum ServerState {
    Running,
    ShutDown,
}

#[derive(Debug)]
pub enum Command {
    Say {
        text: String,
        id: u64,
    },
    Count {
        reply: oneshot::Sender<usize>,
    },
    Join {
        username: String,
        join_tx: oneshot::Sender<(
            broadcast::Receiver<String>,
            watch::Receiver<ServerState>,
            u64,
        )>,
    },
    Leave {
        id: u64,
    },
}

#[derive(Debug)]
struct LeaveGuard {
    id: u64,
    cmd_tx: mpsc::Sender<Command>,
}

impl Drop for LeaveGuard {
    fn drop(&mut self) {
        let id = self.id;

        let tx = self.cmd_tx.clone();
        tokio::spawn(async move {
            tx.send(Command::Leave { id }).await.unwrap();
        });
    }
}

#[derive(Debug)]
pub struct ChatClient {
    pub cmd_tx: mpsc::Sender<Command>,
}

impl ChatClient {
    async fn say(&self, text: String, id: u64) {
        self.cmd_tx.send(Command::Say { text, id }).await.unwrap();
    }

    async fn get_count(&self) -> usize {
        let (count_tx, count_rx) = oneshot::channel::<usize>();
        self.cmd_tx
            .send(Command::Count { reply: count_tx })
            .await
            .unwrap();

        let count = count_rx.await.unwrap();
        count
    }

    async fn join(
        &self,
        username: String,
    ) -> (
        broadcast::Receiver<String>,
        watch::Receiver<ServerState>,
        u64,
    ) {
        let (join_tx, join_rx) = oneshot::channel::<(
            broadcast::Receiver<String>,
            watch::Receiver<ServerState>,
            u64,
        )>();

        self.cmd_tx
            .send(Command::Join { username, join_tx })
            .await
            .unwrap();

        let (chat_tx, watch_tx, id) = join_rx.await.unwrap();
        (chat_tx, watch_tx, id)
    }

    // async fn leave(&self, id: u64) {
    //     self.cmd_tx.send(Command::Leave { id }).await.unwrap();
    // }
}

pub async fn run_chat_server(
    mut cmd_rcv: mpsc::Receiver<Command>,
    chat_tx: broadcast::Sender<String>,
    mut watch_rcv: watch::Receiver<ServerState>,
) {
    let mut users: HashMap<u64, String> = HashMap::new();

    loop {
        tokio::select! {
            // listen to commands sent by clients
            res1 = cmd_rcv.recv() => {
                match res1 {
                    Some(cmd) => {
                        // handle command
                        match cmd {
                            Command::Say { text, id } => {
                                // send chat msg to all other client subscribers
                                // of broadcast channel

                                let Some(username) = users.get(&id) else {
                                    println!("Username not found");
                                    return ();
                                };

                                chat_tx.send(format!("{username}: {text}\n")).unwrap();
                            },
                            Command::Count { reply } => {
                                reply.send(users.len()).unwrap();
                            },
                            Command::Join { username, join_tx } => {
                                //maintain userlist
                                let id: u64 = (users.len()+1).try_into().unwrap();
                                users.insert(id, username.clone());

                                // write msg to all clients
                                chat_tx.send(format!("{} joined..\n", username)).unwrap_or_else(|e| {
                                    // fails to send for first client because there arent any receiver
                                    println!("{:?}",e);
                                    0
                                });

                                // return join_tx receiver and watch_rcv to handle_client
                                join_tx.send((chat_tx.subscribe(), watch_rcv.clone(), id)).unwrap();
                            },
                            Command::Leave { id } => {
                                let Some(username) = users.get(&id) else {
                                    println!("Username not found");
                                    return ();
                                };

                                chat_tx.send(format!("{} left..\n", username)).unwrap();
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
    client: ChatClient,
) -> Result<(), ()> {
    println!(
        "New connection on thread: {:?}...",
        std::thread::current().id()
    );

    let (read_half, mut write_half) = stream.into_split();
    let mut line = BufReader::new(read_half).lines();

    write_client(&mut write_half, "Enter your username to join. \n")
        .await
        .unwrap();

    let username = match line.next_line().await.unwrap() {
        Some(text) => {
            if text == "" {
                String::from("Anon")
            } else {
                text
            }
        }
        None => String::from("Anon"),
    };

    let (mut chat_rcv, mut watch_rcv, id) = client.join(username).await;

    // Leave guard for detecting when client's loop breaks/ends
    let guard = LeaveGuard {
        id,
        cmd_tx: client.cmd_tx.clone(),
    };

    loop {
        // tokio select:
        tokio::select! {
            // either read msg from user -> and send that msg to channel

            // replaced BufReader::new().read_line() with next_line so that
            // select doesnt cut incoming msg in half when subscriber sees new msg
            res1 =  line.next_line() => {
                match res1 {
                    Ok(Some(msg)) if &msg == "/count" => {
                        let count = client.get_count().await;
                        let res = format!("User count: {:?}\n",count);
                        write_client(&mut write_half, &res).await.unwrap();
                    },
                    Ok(Some(msg)) => {
                        // msg will be sent by actor when prompted by command
                        // sender.send(format!("{socket_addr}: {msg}\n")).unwrap();

                        // send Say command defined via mpsc Sender
                        // defined inside ChatClient struct
                        // will be received by actor (cmd_rcv)
                        client.say(format!("{msg}"), id).await;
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
            res2 =  chat_rcv.recv() => {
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
