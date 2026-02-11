//#![warn(missing_debug_implementations, rust_2018_idioms, missing_docs)]
#![warn(rust_2018_idioms, missing_debug_implementations)]
#![allow(unused)]
use std::fmt;
use std::fmt::Display;
use std::io::{Cursor, Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::net::{TcpListener, TcpStream};

use log::{error, info};

use crate::metadata::print_hexdump;
use crate::read_traits::{ReadInt, ReadString};

type CursorVec = Cursor<Vec<u8>>;

#[derive(Debug)]
pub struct Request {
    #[allow(unused)]
    pub size: i32,

    pub header: ReqHdr,
    #[allow(unused)]
    pub body: ReqBody,
}

impl Request {
    pub fn from_stream(stream: &mut TcpStream) -> Option<Self> {
        let size = stream.read_i32()?;
        let mut req_bytes = vec![0_u8; size as usize];
        if let Err(e) = stream.read_exact(&mut req_bytes) {
            println!("Failed to read the request of size({size}): {e}");
            return None;
        }
        print_hexdump(&req_bytes, "Request");

        let mut cursor = Cursor::new(req_bytes);

        let req_api_key = cursor.read_u16()?;
        let req_api_ver = cursor.read_u16()?;
        let correlation_id = cursor.read_u32()?;
        let client_id = cursor.read_string()?;

        let _tag = cursor.read_u8()?;

        let header = ReqHdr {
            req_api_key,
            req_api_ver,
            correlation_id,
            client_id,
        };

        let body = match req_api_key {
            75 => {
                let desc = DescribeTopicPartitionsBody::from_stream(&mut cursor)?;
                ReqBody::DescribeTopicPartitions(desc)
            }
            18 => ReqBody::ApiVer(ApiVerReqBody {}),
            1 => ReqBody::Fetch(FetchReqBody{}),
            _ => ReqBody::Other(OtherReqBody {}),
        };

        Some(Self { size, header, body })
    }
}

impl Display for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let _ = writeln!(f, "size: {}", self.size);
        let _ = writeln!(f, "header: {}", self.header);
        writeln!(f, "body: {}", self.body)
    }
}

#[derive(Debug)]
pub struct ReqHdr {
    pub req_api_key: u16,
    pub req_api_ver: u16,
    pub correlation_id: u32,
    #[allow(unused)]
    pub client_id: String,
}

impl Display for ReqHdr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let _ = write!(f, "req_api_key: {}, ", self.req_api_key);
        let _ = write!(f, "req_api_ver: {}, ", self.req_api_ver);
        let _ = write!(f, "correlation_id: {}, ", self.correlation_id);
        write!(f, "client_id: {}", self.client_id)
    }
}

#[derive(Debug)]
pub enum ReqBody {
    ApiVer(ApiVerReqBody),
    DescribeTopicPartitions(DescribeTopicPartitionsBody),
    Fetch(FetchReqBody),
    Other(OtherReqBody),
}

impl Display for ReqBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReqBody::ApiVer(_) => write!(f, ""),
            ReqBody::DescribeTopicPartitions(b) => write!(f, "{b}"),
            ReqBody::Fetch(_) => write!(f, ""),
            ReqBody::Other(_) => write!(f, ""),
        }
    }
}

#[derive(Debug)]
pub struct ApiVerReqBody {}

#[derive(Debug)]
pub struct DescribeTopicPartitionsBody {
    pub topics: Vec<String>,
    pub partition_limit: u32,
}

impl DescribeTopicPartitionsBody {
    fn from_stream(cursor: &mut CursorVec) -> Option<Self> {
        let mut topics = Vec::new();
        let n_topics = cursor.read_u8()? - 1;
        for _ in 0..n_topics {
            let topic = cursor.read_compact_string()?;
            topics.push(topic);
            let _tag = cursor.read_u8()?;
        }

        let partition_limit = cursor.read_u32()?;
        let _discard = cursor.read_u8()?;
        let _tag = cursor.read_u8()?;

        Some(Self {
            topics,
            partition_limit,
        })
    }
}

impl Display for DescribeTopicPartitionsBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let _ = write!(f, "topics: {:?}, ", self.topics);
        write!(f, "partition_limit: {}", self.partition_limit)
    }
}

#[derive(Debug)]
pub struct FetchReqBody {}

#[derive(Debug)]
pub struct OtherReqBody {}
