#![allow(unused)]
use std::net::{TcpListener, TcpStream};
use std::fmt::Display;
use std::fmt;
use std::io::{Read, Write, Cursor};
use std::net::{ToSocketAddrs, SocketAddr};

use log::{info, error};

pub struct Response {
    size: i32,
    correlation_id: u32,
    hdr_ver: u8,
    body: RespBody
}

impl Response {
    pub fn new_api_versions(correlation_id: u32, error_code: u16) -> Self {
        let body = {
            let mut api_keys = Vec::new();

            let api_key = ApiKey {
                api_key: 18, //ApiVersions
                min_ver: 0,
                max_ver: 4,
                tag_buffer: 0,
            };
            api_keys.push(api_key);

            let api_key = ApiKey {
                api_key: 75, //DescribeTopicPartitions
                min_ver: 0,
                max_ver: 0,
                tag_buffer: 0,
            };
            api_keys.push(api_key);

            RespBody::ApiVer(ApiVerRespBody 
                {error_code, api_keys, throttle_time_ms: 0, tag_buffer: 0}
            )
        };
        Self {
            size: 0,
            correlation_id,
            hdr_ver: 0,
            body
        }
    }

    pub fn new_describe_topic_partitions(correlation_id: u32, _error_code: u16, name: &str) -> Self {
        let desc_body = DescribeTopicPartitionsRespBody::new(name);
        let body = RespBody::DescribeTopicPartitions(desc_body);
        Self {
            size: 0,
            correlation_id,
            hdr_ver: 1,
            body
        }
    }

    pub fn new_other(correlation_id: u32, error_code: u16) -> Self {
        let size = 0;
        let body = RespBody::Other(OtherRespBody { error_code });
        Self {
            size,
            correlation_id,
            hdr_ver: 0,
            body
        }
    }


    pub fn to_bytes(&self) -> Vec<u8> {
        let mut response = Vec::<u8>::new();
        let _ = response.write(&self.size.to_be_bytes());
        let _ = response.write(&self.correlation_id.to_be_bytes());

        if self.hdr_ver == 1 {
            let tag = 0_u8;
            let _ = response.write(&tag.to_be_bytes());
        }

        self.body.to_bytes(&mut response); 

        info!("res-len: {}", response.len());

        let len = (response.len() - 4) as i32;
        //let len = 39 as i32;
        let len_bytes = len.to_be_bytes();
        for (i, b) in len_bytes.iter().enumerate() {
            response[i] = *b;
        }

        response
    }
}

impl Display for Response {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        let rbytes = self.to_bytes();
        let sz_bytes = rbytes.get(0..4).ok_or(std::fmt::Error{})?;
        let _ = writeln!(f, "{sz_bytes:?}\t//message size: {}", self.size);

        let corr_bytes = rbytes.get(4..8).ok_or(std::fmt::Error{})?;
        let _ = writeln!(f, "{corr_bytes:?}\t//correlation_id: {}", self.correlation_id);

        write!(f, "{}", self.body)


        /*
        let mut s = format!("Response (size: {}, correlation_id: {}, body: {})", 
            self.size,  self.correlation_id, self.body);
        s += "bytes:\n";
        for ch in bytes.chunks_exact(4) {
            s += &format!("{ch:?}\n");
        }
        */

        //write!(f, "{s}")
    }
}

pub enum RespBody {
    ApiVer(ApiVerRespBody),
    DescribeTopicPartitions(DescribeTopicPartitionsRespBody),
    Other(OtherRespBody)
}

impl RespBody {
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        match self {
            RespBody::ApiVer(b) => {b.to_bytes(write_to);},
            RespBody::DescribeTopicPartitions(b) => {b.to_bytes(write_to);},
            RespBody::Other(b) => {b.to_bytes(write_to);},
        }
    }
}

impl Display for RespBody {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        match self {
            RespBody::ApiVer(b) => write!(f, "{b}"),
            RespBody::DescribeTopicPartitions(b) => {write!(f, "{b}")},
            RespBody::Other(b) => write!(f, "{b}"),
        }
    }
}

pub struct ApiVerRespBody {
    pub error_code: u16,
    pub api_keys: Vec<ApiKey>,
    pub throttle_time_ms: u32,
    pub tag_buffer: u8
}

impl Display for ApiVerRespBody {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        let mut body_bytes = Vec::<u8>::new();
        self.to_bytes(&mut body_bytes);

        let mut start = 0;
        let mut end = 2;
        let tmp_bytes = body_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t\t//error code: {}", self.error_code);

        start = end;
        end += 1;
        let tmp_bytes = body_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t\t\t//api_keys array length: {}", self.api_keys.len());

        for k in &self.api_keys {
            let _ = write!(f, "{k}");
        }
        end += 7*self.api_keys.len();

        start = end;
        end += 4;
        let tmp_bytes = body_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t//throttle: {}", self.throttle_time_ms);

        start = end;
        end += 1;
        let tmp_bytes = body_bytes.get(start..end).ok_or(std::fmt::Error)?;
        writeln!(f, "{tmp_bytes:?}\t\t\t//tag: {}", self.tag_buffer)
    }
}

impl ApiVerRespBody {
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.error_code.to_be_bytes());

        //First, the length N + 1 is given as an UNSIGNED_VARINT for COMPACT_ARRAY
        let len = (self.api_keys.len() + 1) as u8;
        info!("n-keys: {}", len - 1);
        let _ = write_to.write(&len.to_be_bytes());
        for key in &self.api_keys {
            key.to_bytes(write_to);
        }

        let _ = write_to.write(&self.throttle_time_ms.to_be_bytes());
        let _ = write_to.write(&self.tag_buffer.to_be_bytes());
    }
}

pub struct DescribeTopicPartitionsRespBody {
    pub throttle_time_ms: u32,
    pub topics: Vec<Topic>,
}

impl DescribeTopicPartitionsRespBody {
    fn new(name: &str) -> Self {
        let throttle_time_ms = 0;
        let topics = vec![Topic::new(name)];
        Self {
            throttle_time_ms,
            topics,
        }
    }

    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.throttle_time_ms.to_be_bytes());

        let len = self.topics.len() as u8 + 1  ;
        println!("topics-len: {len}");
        let _ = write_to.write(&len.to_be_bytes());
        for t in &self.topics {
            t.to_bytes(write_to);
        }

        let next_cursor = -1_i8;
        let _ = write_to.write(&next_cursor.to_be_bytes());

        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());
    }
}

impl Display for DescribeTopicPartitionsRespBody {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        let mut body_bytes = Vec::<u8>::new();
        self.to_bytes(&mut body_bytes);

        let start = 0;
        let end = 4;
        let tmp_bytes = body_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t\t//throtle: {}", self.throttle_time_ms);
        for t in &self.topics {
            let _ = write!(f, "{t}");
        }

        write!(f, "")
    }
}

pub struct OtherRespBody {
    pub error_code: u16,
}

impl OtherRespBody {
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.error_code.to_be_bytes());
    }
}

impl Display for OtherRespBody {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        write!(f, "OtherRespBody(error_code: {})", self.error_code)
    }
}

#[derive(Debug, Clone)]
pub struct ApiKey {
    api_key: u16,
    min_ver: u16,
    max_ver: u16,
    tag_buffer: u8,
}

impl ApiKey {
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.api_key.to_be_bytes());
        let _ = write_to.write(&self.min_ver.to_be_bytes());
        let _ = write_to.write(&self.max_ver.to_be_bytes());
        let _ = write_to.write(&self.tag_buffer.to_be_bytes());
    }
}

impl Display for ApiKey {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        let mut key_bytes = Vec::<u8>::new();
        self.to_bytes(&mut key_bytes);

        let mut start = 0;
        let mut end = 2;
        let tmp_bytes = key_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t\t//api_key: {}", self.api_key);

        start = end;
        end += 2;
        let tmp_bytes = key_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t\t//min ver: {}", self.min_ver);

        start = end;
        end += 2;
        let tmp_bytes = key_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t\t//max ver: {}", self.max_ver);

        start = end;
        end += 1;
        let tmp_bytes = key_bytes.get(start..end).ok_or(std::fmt::Error)?;
        writeln!(f, "{tmp_bytes:?}\t\t\t//tag: {}", self.tag_buffer)
    }
}

pub struct Topic {
    err_code: u16,
    name: String,
    id: Vec<u8>,
    is_internal: bool,
    partitions: Vec<Partition>, 
    operations: u32,
}

impl Topic {
    fn new(name: &str) -> Self {
        Self {
            err_code: 3,
            name: name.to_string(),
            id: vec![0,0,0,0,  0,0,0,0,  0,0,0,0,  0,0,0,0],
            is_internal: false,
            partitions: Vec::new(),
            operations: 0,
        }
    }

    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.err_code.to_be_bytes());

        let len = self.name.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        let _ = write_to.write(self.name.as_bytes());

        let _ = write_to.write(&self.id);
        let _ = write_to.write(&(self.is_internal as u8).to_be_bytes());

        let len = self.partitions.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        // TODO: serialize Partitions here 

        let _ = write_to.write(&self.operations.to_be_bytes());

        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());
    }

}

impl Display for Topic {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        write!(f, "topic-display-not-impl")
    }
}

struct Partition {} /* TODO */
