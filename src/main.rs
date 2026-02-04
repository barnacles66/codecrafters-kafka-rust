#![allow(unused)]
use std::net::{TcpListener, TcpStream};
use std::fmt::Display;
use std::fmt;
use std::io::{Read, Write, Seek, Cursor};
use std::net::{ToSocketAddrs, SocketAddr};

use log::{trace, info, error};
use serde::ser::{Serialize, Serializer, SerializeStruct};
use serde::ser;

//mod kafka_serde;
//use kafka_serde::KafkaSerializer;

trait ReadInt: std::io::Read  {
    fn read_i32(&mut self) -> Option<i32> {
        let mut i32_bytes = [0_u8; 4];
        if let Err(e) = self.read_exact(&mut i32_bytes) {
            error!("Failed to read from TcpStream: {e}");
            return None;
        }
        let i32_num = i32::from_be_bytes(i32_bytes);

        Some(i32_num)
    }

    fn read_u32(&mut self) -> Option<u32> {
        let mut u32_bytes = [0_u8; 4];
        if let Err(e) = self.read_exact(&mut u32_bytes) {
            error!("Failed to read from TcpStream: {e}");
            return None;
        }
        let u32_num = u32::from_be_bytes(u32_bytes);

        Some(u32_num)
    }

    fn read_u16(&mut self) -> Option<u16> {
        let mut u16_bytes = [0_u8; 2];
        if let Err(e) = self.read_exact(&mut u16_bytes) {
            error!("Failed to read from TcpStream: {e}");
            return None;
        }
        let u16_num = u16::from_be_bytes(u16_bytes);

        Some(u16_num)
    }

    fn read_u8(&mut self) -> Option<u8> {
        let mut u8_bytes = [0_u8; 1];
        if let Err(e) = self.read_exact(&mut u8_bytes) {
            error!("Failed to read from TcpStream: {e}");
            return None;
        }
        let u8_num = u8::from_be_bytes(u8_bytes);

        Some(u8_num)
    }
}

trait ReadString: std::io::Read + ReadInt {
    fn read_compact_string(&mut self) -> Option<String> {
        let string_len = self.read_u8()? - 1;

        let mut buf = vec![0_u8; string_len as usize];
        if let Err(e) = self.read_exact(&mut buf) {
            error!("Failed to read the client_id: {e}");
            return None;
        }
        let the_string = match String::from_utf8(buf) {
            Ok(c) => c,
            Err(e) => {
                error!("Received client-id is not in UTF-8: {e}");
                return None;
            }
        };

        Some(the_string)
    }

    fn read_string(&mut self) -> Option<String> {
        let string_len = self.read_u16()?;

        let mut buf = vec![0_u8; string_len as usize];
        if let Err(e) = self.read_exact(&mut buf) {
            error!("Failed to read the client_id: {e}");
            return None;
        }
        let the_string = match String::from_utf8(buf) {
            Ok(c) => c,
            Err(e) => {
                error!("Received client-id is not in UTF-8: {e}");
                return None;
            }
        };

        Some(the_string)
    }
}

impl ReadInt for TcpStream {}
impl ReadString for TcpStream {}

type CursorVec = Cursor<Vec<u8>>;

impl  ReadInt for CursorVec {}
impl ReadString for CursorVec {}

//impl ReadInt for &mut [u8] {}

struct Request {
    #[allow(unused)]
    size: i32,

    header: ReqHdr,
    #[allow(unused)]
    body: ReqBody,
    
}

impl Request {
    fn from_stream(stream: &mut TcpStream) -> Option<Self> {

        let size = stream.read_i32()?;
        let mut req_bytes = vec![0_u8; size as usize];
        if let Err(e) = stream.read_exact(&mut req_bytes) {
            println!("Failed to read the request of size({size}): {e}");
            return None;
        }
    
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
            },
            _ => ReqBody::Other(OtherReqBody{})
        };

        Some(Self{size, header, body})
    }
}

impl Display for Request {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        writeln!(f, "size: {}", self.size);
        writeln!(f, "header: {}", self.header);
        writeln!(f, "body: {}", self.body)
    }
}

struct ReqHdr {
    req_api_key: u16,
    req_api_ver: u16,
    correlation_id: u32,
    #[allow(unused)]
    client_id: String,
}

impl Display for ReqHdr {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        write!(f, "req_api_key: {}, ", self.req_api_key);
        write!(f, "req_api_ver: {}, ", self.req_api_ver);
        write!(f, "correlation_id: {}, ", self.correlation_id);
        write!(f, "client_id: {}", self.client_id)
    }

}

enum ReqBody {
    ApiVer(ApiVerReqBody),
    DescribeTopicPartitions(DescribeTopicPartitionsBody),
    Other(OtherReqBody),
}

impl Display for ReqBody {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        match self {
            ReqBody::ApiVer(_) => write!(f, ""),
            ReqBody::DescribeTopicPartitions(b) => write!(f, "{b}"),
            ReqBody::Other(_) => write!(f, ""),
        }
    }
}

struct ApiVerReqBody {}

struct DescribeTopicPartitionsBody {
    topics: Vec<String>,
    partition_limit: u32,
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

        Some(Self {topics, partition_limit})
    }

}

impl Display for DescribeTopicPartitionsBody {
    fn fmt(&self, f:&mut fmt::Formatter) -> fmt::Result {
        let _ = write!(f, "topics: {:?}, ", self.topics);
        write!(f, "partition_limit: {}", self.partition_limit)
    }
}

struct OtherReqBody {}

struct Response {
    size: i32,
    correlation_id: u32,
    hdr_ver: u8,
    body: RespBody
}

impl Response {
    fn new(size: i32, correlation_id: u32, api_key: u16, error_code: u16) -> Self { 
        let body = match api_key {
            18 => { 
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
            },
            _ => RespBody::Other(OtherRespBody{
                error_code
            }),
        };

        Self {
            size,
            correlation_id,
            hdr_ver: 0,
            body
        }
    }

    fn new_api_versions(correlation_id: u32, error_code: u16) -> Self {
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

    fn new_describe_topic_partitions(correlation_id: u32, _error_code: u16, name: &str) -> Self {
        let desc_body = DescribeTopicPartitionsRespBody::new(name);
        let body = RespBody::DescribeTopicPartitions(desc_body);
        Self {
            size: 0,
            correlation_id,
            hdr_ver: 1,
            body
        }
    }

    fn new_other(correlation_id: u32, error_code: u16) -> Self {
        let size = 0;
        let body = RespBody::Other(OtherRespBody { error_code });
        Self {
            size,
            correlation_id,
            hdr_ver: 0,
            body
        }
    }


    fn to_bytes(&self) -> Vec<u8> {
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

enum RespBody {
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

struct ApiVerRespBody {
    error_code: u16,
    api_keys: Vec<ApiKey>,
    throttle_time_ms: u32,
    tag_buffer: u8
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

struct DescribeTopicPartitionsRespBody {
    throttle_time_ms: u32,
    topics: Vec<Topic>,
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

        let mut start = 0;
        let mut end = 4;
        let tmp_bytes = body_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t\t//throtle: {}", self.throttle_time_ms);
        for t in &self.topics {
            let _ = write!(f, "{t}");
        }

        write!(f, "")
    }
}

struct OtherRespBody {
    error_code: u16,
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
struct ApiKey {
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

struct Topic {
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


struct KafkaListener {
    sock_addr: SocketAddr,
    listener: TcpListener,
}

impl KafkaListener {
    fn new<A>(addr: A) -> Option<Self>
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



    fn start(&self) {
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

struct KafkaServer {}

impl KafkaServer {

    fn api_versions(&self, req: &Request) -> Option<Response> {
        let mut error_code = 0;
        if req.header.req_api_ver > 4 {
            error_code = 35;
        } 

        let response = Response::new_api_versions(req.header.correlation_id, error_code);

        Some(response)
    }

   fn describe_topic_partitions(&self, req: &Request) -> Option<Response> {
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
        let response = Response::new(0, req.header.correlation_id, 10, 0);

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

fn main() {
    colog::init();

    let host_port = "127.0.0.1:9092";

    let Some(listener) = KafkaListener::new(host_port) else {
        return;
    };

    listener.start();
    
}
