#![allow(unused_imports)]
use std::net::{TcpListener, TcpStream};
use std::fmt::Display;
use std::io::{Read, Write};

use log::{trace, info, error};
use serde::ser::{Serialize, Serializer, SerializeStruct};
use serde::ser;

//mod kafka_serde;
//use kafka_serde::KafkaSerializer;

struct Response {
    size: u32,
    correlation_id: u32,
}

impl Response {
    fn to_bytes(&self) -> Vec<u8> {
        let mut response = Vec::<u8>::new();
        let _ = response.write(&self.size.to_be_bytes());
        let _ = response.write(&self.correlation_id.to_be_bytes());

        response
    }
}

/*
impl Serialize for Response {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer {
        
        let mut state = serializer.serialize_struct("Response", 2)?;
        state.serialize_field("size", &self.size)?;
        state.serialize_field("correlation_id", &self.correlation_id)?;
        state.end()
    }
}
*/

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
    
     for tcp_stream_res in listener.incoming() {
         let mut tcp_stream = match tcp_stream_res {
             Ok(stream) => stream, 
             Err(e) => {
                 error!("error: {e}");
                 continue;
             }
         };

         let mut buf = [0_u8; 4];
         if let Err(e) = tcp_stream.read_exact(&mut buf) {
             error!("Failed to read from the stream: {e}");
             continue;
         }

         let response = Response {size: 0, correlation_id: 7};
         if let Err(e) = tcp_stream.write_all(&response.to_bytes()) {
             error!("Failed to write to stream: {e}");
             continue;
         }
         info!("Wrote to the TCP stream");



     }
}
