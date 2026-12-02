use std::{io::Read, net::TcpListener};

fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").unwrap();

    loop {
        for stream_res in listener.incoming() {
            let mut stream = stream_res.unwrap();

            println!("New connection...");

            let mut buff: [u8; 100] = [0; 100];
            match stream.read(&mut buff) {
                Ok(0) => {
                    //0 bytes read, meaning client close connection
                    println!("Connection closed.");
                    break;
                }
                Ok(n) => {
                    // some bytes read, interpret it
                    print!("{}", String::from_utf8_lossy(&buff));
                    continue;
                }
                Err(e) => {
                    println!("Error: {e}");
                    break;
                }
            }
        }
    }
}
