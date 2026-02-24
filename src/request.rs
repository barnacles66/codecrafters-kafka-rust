//#![warn(missing_debug_implementations, rust_2018_idioms, missing_docs)]
#![warn(rust_2018_idioms, missing_debug_implementations)]
#![allow(unused)]
use std::fmt;
use std::fmt::Display;
use std::io::{Cursor, Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::net::{TcpListener, TcpStream};

use log::{error, info, trace};

use crate::metadata::print_hexdump;
use crate::read_traits::{ReadInt, ReadString, ReadKafkaPrimitives};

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
        info!("### Request ###");
        let size = stream.read_i32("")?;
        let mut req_bytes = vec![0_u8; size as usize];
        if let Err(e) = stream.read_exact(&mut req_bytes) {
            println!("Failed to read the request of size({size}): {e}");
            return None;
        }
        print_hexdump(&req_bytes, "Request");

        let mut cursor = Cursor::new(req_bytes);

        let req_api_key = cursor.read_u16("\tApi Key")?;
        let req_api_ver = cursor.read_u16("\tApi Version")?;
        let correlation_id = cursor.read_u32("")?;
        let client_id = cursor.read_string("\tClient ID")?;

        let _tag = cursor.read_u8("\tTag buffer")?;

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
            1 => {
                let fetch = FetchReqBody::from_stream(&mut cursor)?;
                ReqBody::Fetch(fetch)
            },
            0 => {
                let produce = ProduceReqBody::from_stream(&mut cursor)?;
                ReqBody::Produce(produce)
            },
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
    Produce(ProduceReqBody),
    Other(OtherReqBody),
}

impl Display for ReqBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReqBody::ApiVer(_) => write!(f, ""),
            ReqBody::DescribeTopicPartitions(b) => write!(f, "{b}"),
            ReqBody::Fetch(b) => write!(f, "{b:?}"),
            ReqBody::Produce(b) => write!(f, "{b:?}"),
            ReqBody::Other(b) => write!(f, "{b:?}"),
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
        info!("### DescribeTopicPartitionsBody ###");
        let mut topics = Vec::new();
        let n_topics = cursor.read_u8("n_Topics")? - 1;
        for _ in 0..n_topics {
            let topic = cursor.read_compact_string("\tTopic_name")?;
            topics.push(topic);
            let _tag = cursor.read_u8("")?;
        }

        let partition_limit = cursor.read_u32("")?;
        let _discard = cursor.read_u8("")?;
        let _tag = cursor.read_u8("")?;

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
pub struct FetchReqBody {
    max_wait_ms: u32,
    min_bytes: u32,
    max_bytes: u32,
    isolation_level: u8,
    pub session_id: u32,
    pub session_epoch: u32,
    pub topics: Vec<Vec<u8>>,
}

impl FetchReqBody {
    fn from_stream(cursor: &mut CursorVec) -> Option<Self> {
        info!("### Fetch request body ###");
        let max_wait_ms = cursor.read_u32("Max wait ms")?;
        let min_bytes = cursor.read_u32("Min bytes")?;
        let max_bytes = cursor.read_u32("Max bytes")?;
        let isolation_level = cursor.read_u8("Isolation level")?;
        let session_id = cursor.read_u32("Session ID")?;
        let session_epoch = cursor.read_u32("Session Epoch")?;
        let topics_len = cursor.read_u8("n-Topics")? - 1;
        let mut topics = Vec::new();
        if topics_len > 0 {
            let topic_uuid = cursor.read_uuid("Topic UUID")?;
            topics.push(topic_uuid);
        } 
        //TODO read remaining part of Fetch Request body

        Some(Self {
            max_wait_ms,
            min_bytes,
            max_bytes,
            isolation_level,
            session_id,
            session_epoch,
            topics
        })
        
    }
}

#[derive(Debug)]
pub struct ProduceReqBody {
    ///The transactional ID, or null if the producer is not transactional.
    transactional_id: String, //COMPACT_NULLABLE_STRING

    ///The number of acknowledgments the producer requires the leader to have received before
    ///considering a request complete. Allowed values: 0 for no acknowledgments, 1 for only the
    ///leader and -1 for the full ISR.
    acks: i16,

    ///The timeout to await a response in milliseconds.
    timeout_ms: u32,

    pub topics: Vec<ProduceTopic>,
}

impl ProduceReqBody {
    fn from_stream(cursor: &mut CursorVec) -> Option<Self> {
        info!("\t### Produce request body ###");

        let len = cursor.read_u8("\t\tTransactional_id")?;
        assert_eq!(len, 0);
        let transactional_id = String::new();
        let acks = cursor.read_i16("\t\tAcks")?;
        let timeout_ms = cursor.read_u32("\t\tTimeout_ms")?;

        let n = cursor.read_u8("\t\tn-topics+1")? - 1; //TODO: this is an unsigned varint
        let topics = (0..n).into_iter()
            .map(|_| ProduceTopic::from_stream(cursor))
            .take_while(Option::is_some)
            .filter_map(|topic_opt| topic_opt)
            .collect::<Vec<ProduceTopic>>();

        if topics.len() != n as usize {
            error!("Mismatch: n-topics: {n}, read  topics: {}", topics.len());
        }

        Some(Self {
            transactional_id,
            acks,
            timeout_ms,
            topics,
        })
    }
}

#[derive(Debug)]
pub struct ProduceTopic {
    pub name: String,
    pub partitions: Vec<ProducePartition>
}

impl ProduceTopic {
    fn from_stream(cursor: &mut CursorVec) -> Option<Self> {
        info!("\t\t### Produce topic###");
        trace!("\t\t\tHere-01");
        let name = cursor.read_compact_string("\t\t\tTopic name")?;
        trace!("\t\t\tHere-02");
        let n = cursor.read_u8("\t\t\tn-partitions+1")? - 1; //TODO: this is an unsigned varint
        trace!("\t\t\tHere-03");
        let partitions = (0..n).into_iter()
            .map(|_| ProducePartition::from_stream(cursor))
            .take_while(Option::is_some)
            .filter_map(|partition_opt| partition_opt)
            .collect::<Vec<ProducePartition>>();

        let _tag = cursor.read_u8("Tag");

        trace!("\t\t\tHere-04");
        Some(Self {
            name,
            partitions,
        })
    }
}

#[derive(Debug)]
pub struct ProducePartition {
    pub index: u32,
    pub batch_size: u32,
    pub record_batch_bytes: Vec<u8>,
    //record_batches: Vec<ProduceRecordBatch>,
}

impl ProducePartition {
    fn from_stream(cursor: &mut CursorVec) -> Option<Self> {
        info!("\t\t\t### Produce partition###");
        let index = cursor.read_u32("\t\t\t\tPartition index")?;
        let batch_size = cursor.read_unsigned_varint("\t\t\t\tBatch size+1")? - 1;
        let mut buf = vec![0_u8; batch_size as usize];
        if let Err(e) = cursor.read_exact(&mut buf) {
            error!("Failed to read record batch from the cursor: {e}");
            return None;
        }

        let _tag = cursor.read_u8("\t\t\t\tTag");
        info!("\t\t\t\tHHH-read record batch");

        Some(Self {
            index,
            batch_size,
            record_batch_bytes: buf,
        })
    }
}

/*
pub struct ProduceRecordBatch {
    pub base_offset: i64,
    batch_size: u32,
    partition_leader_epoch: i32,
    magic_byte: u8,
    crc: u32,
    attributes: u16,
    last_offset_delta: u32,
    first_timestamp: u64,
    last_timestamp: u64,
    producer_id: u64,
    producer_epoch: u16,
    base_sequence: u32,
    produce_records: Vec<ProduceRecord>,
}

struct ProduceRecord {
    record_size: u32,
    attributes: u8,


}
*/

#[derive(Debug)]
pub struct OtherReqBody {}
