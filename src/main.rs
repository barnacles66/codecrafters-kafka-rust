#![allow(unused_imports)]
use std::net::TcpListener;
use std::fmt::Display;

use log::{trace, info, error};
use serde::ser::{Serialize, Serializer, SerializeStruct};
use serde::ser;

mod kafka_serde;
use kafka_serde::KafkaSerializer;

struct Response {
    size: u32,
    correlation_id: u32,
}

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

fn main() {
    colog::init();
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    //info!("Logs from your program will appear here!");

    let host_port = "127.0.0.1:9092";

    let serializer = KafkaSerializer{};
    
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
                 continue;
             }
         }

         let response = Response {size: 0, correlation_id: 7};
         let _ = response.serialize(serializer.clone());

     }
}
