#![allow(unused)]
use std::net::{TcpListener, TcpStream};
use std::fmt::Display;
use std::fmt;
use std::io::{Read, Write, Cursor};
use std::net::{ToSocketAddrs, SocketAddr};

use log::{info, error};

use crate::request::{Request, ReqBody};
use crate::response::Response;

pub struct KafkaListener {
    pub sock_addr: SocketAddr,
    pub listener: TcpListener,
}

impl KafkaListener {
    pub fn new<A>(addr: A) -> Option<Self>
        where A: ToSocketAddrs + std::fmt::Debug

    {
        let sock_addr = addr.to_socket_addrs().ok()?.next()?; 

        let listener = match TcpListener::bind(sock_addr) {
             Ok(l) => l,
             Err(e) => {
                 error!("Failed to bind to {:?}: {e}", sock_addr);
                 return None;
             }
         };

        Some(Self{sock_addr, listener})
    }

    pub fn start(&self) {
        info!("Listening on {}", self.sock_addr);
        let mut handles = Vec::new();
        let mut handles_reinsert = Vec::new();
        for tcp_stream_res in self.listener.incoming() {
            info!("Received a new connection: {tcp_stream_res:?}");
            let tcp_stream = match tcp_stream_res {
                Ok(stream) => stream, 
                Err(e) => {
                    error!("error: {e}");
                    continue;
                }
            };

            let th = std::thread::spawn(move || {
                let server = KafkaServer{};
                server.run(tcp_stream);
            });

            handles.push(th);

            while let Some(th) = handles.pop() {
                if th.is_finished() {
                    let _ = th.join();
                    continue;
                }
                handles_reinsert.push(th);
            }

            while let Some(th) = handles_reinsert.pop() {
                handles.push(th);
            }


         }

    }

}

pub struct KafkaServer {}

impl KafkaServer {

    fn api_versions(&self, req: &Request) -> Option<Response> {
        let mut error_code = 0;
        if req.header.req_api_ver > 4 {
            error_code = 35;
        } 

        let response = Response::new_api_versions(req.header.correlation_id, error_code);

        Some(response)
    }

   pub fn describe_topic_partitions(&self, req: &Request) -> Option<Response> {
       let ReqBody::DescribeTopicPartitions(desc_body) = &req.body else {
           return None;
       };

       let name = match desc_body.topics.first() {
           Some(t) => t,
           None => &"FICTIONAL_TOPIC".to_string(),
       };

       let id = req.header.correlation_id;
       let response = Response::new_describe_topic_partitions(id, 0, name);

       Some(response)
    }

    fn other(&self, req: &Request) -> Option<Response> {
        let response = Response::new_other(req.header.correlation_id, 0);

        /*
        let response = Response {
            size: 0, 
            correlation_id: req.correlation_id,
            error_code: 0,
        };
        */

        Some(response)
    }

    fn run(&self, mut tcp_stream: TcpStream) {
        loop {
             let Some(req) = Request::from_stream(&mut tcp_stream) else {
                 error!("Failed to read request from stream.");
                 break;
             };
             info!("Request: {req}");
            
             let Some(response) = (match req.header.req_api_key {
                 18 => self.api_versions(&req),
                 75 => self.describe_topic_partitions(&req),
                 _ => self.other(&req),
             }) else {
                 break;
             };

             info!("{response}");

             
             let response_bytes = response.to_bytes();
             info!("before-writing: {} bytes", response_bytes.len());
             if let Err(e) = tcp_stream.write_all(&response_bytes) {
                 error!("Failed to write to stream: {e}");
                 break;
             }
             info!("Wrote to the TCP stream({tcp_stream:?})");
         }

    }
}
