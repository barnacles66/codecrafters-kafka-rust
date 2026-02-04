#![allow(unused)]
use std::net::{TcpListener, TcpStream};
use std::fmt::Display;
use std::fmt;
use std::io::{Read, Write, Cursor};
use std::net::{ToSocketAddrs, SocketAddr};

use log::{info, error};


//impl ReadInt for &mut [u8] {}

pub mod request;
pub mod response;
pub mod servers;
pub mod read_traits;

use servers::{KafkaServer, KafkaListener};

fn main() {
    colog::init();

    let host_port = "127.0.0.1:9092";

    let Some(listener) = KafkaListener::new(host_port) else {
        return;
    };

    listener.start();
    
}
