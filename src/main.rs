use std::{io::Read, net::TcpListener};

fn main() {
    let listener = TcpListener::bind("127.0.0.1:8080").unwrap();

    match listener.accept() {
        Ok((mut stream, socket)) => {
            println!("Accepted stream on socket: {socket}");

            let mut stream_buff: [u8; 30] = [0; 30];
            stream.read(&mut stream_buff).unwrap();
            print!("{:?}", std::str::from_utf8(&stream_buff).unwrap());
        }
        Err(e) => {
            println!("{e}");
        }
    }
}
