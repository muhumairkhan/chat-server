use std::{io::Read, net::TcpListener};

fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").unwrap();

    match listener.accept() {
        Ok((mut stream, socket)) => {
            println!("Accepted stream on socket: {socket}");

            let mut stream_buff: [u8; 100] = [0; 100];

            // currently main thread blocked by one stream
            loop {
                match stream.read(&mut stream_buff) {
                    Ok(0) => {
                        //0 bytes read, meaning client close connection
                        println!("Connection closed.");
                        break;
                    }
                    Ok(n) => {
                        // some bytes read, interpret it
                        print!("{}", String::from_utf8_lossy(&stream_buff));
                        continue;
                    }
                    Err(e) => {
                        println!("Error: {e}");
                        break;
                    }
                }
            }
        }
        Err(e) => {
            println!("{e}");
        }
    }
}
