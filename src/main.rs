use std::{
    io::Read,
    net::{self, TcpListener},
    thread,
};

async fn handle_client(mut stream: net::TcpStream) {
    let thread_id = thread::current().id();
    println!("New connection on thread: {:?}...", thread_id);

    loop {
        let mut buff: [u8; 100] = [0; 100];
        match stream.read(&mut buff) {
            Ok(0) => {
                //0 bytes read, meaning client close connection
                println!("Connection closed.");
                break;
            }
            Ok(n) => {
                // some bytes read, interpret it
                print!("{:?}: {}", thread_id, String::from_utf8_lossy(&buff));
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
    let listener = TcpListener::bind("127.0.0.1:8080").unwrap();
    println!("Server listening on: 127.0.0.1:8080");

    loop {
        for stream_res in listener.incoming() {
            let stream = stream_res.unwrap();
            tokio::spawn(handle_client(stream));
        }
    }
}
