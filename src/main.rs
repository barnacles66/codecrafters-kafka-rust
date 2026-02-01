#![allow(unused_imports)]
use std::net::TcpListener;
use log::{trace, info, error};

fn main() {
    colog::init();
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    //info!("Logs from your program will appear here!");

    let host_port = "127.0.0.1:9092";
    
    let listener = match TcpListener::bind(host_port) {
         Ok(l) => l,
         Err(e) => {
             error!("Failed to bind to {}: {e}", host_port);
             return;
         }
     };
    trace!("Listening on {host_port}");
    
     for tcp_stream in listener.incoming() {
         match tcp_stream {
             Ok(stream) => {
                 info!("Accepted new connection: {stream:?}");
             }
             Err(e) => {
                 error!("error: {e}");
             }
         }
     }
}
