//#![warn(missing_debug_implementations, rust_2018_idioms, missing_docs)]
#![warn(rust_2018_idioms, missing_debug_implementations)]
#![allow(unused)]
use std::fmt;
use std::fmt::Display;
use std::io::{Cursor, Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::net::{TcpListener, TcpStream};

use log::{error, info};

use std::any::type_name;

use function_name::named;

use unsigned_varint::encode::u8_buffer;
use unsigned_varint::encode::u8 as u8_varint_encode;

use crate::metadata::PartitionRecord;

#[derive(Debug)]
pub struct Response {
    size: i32,
    correlation_id: u32,
    hdr_ver: u8,
    body: RespBody,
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

            let api_key = ApiKey {
                api_key: 1, //Fetch
                min_ver: 0,
                max_ver: 16,
                tag_buffer: 0,
            };
            api_keys.push(api_key);

            let api_key = ApiKey {
                api_key: 0, //Produce
                min_ver: 0,
                max_ver: 11,
                tag_buffer: 0,
            };
            api_keys.push(api_key);

            RespBody::ApiVer(ApiVerRespBody {
                error_code,
                api_keys,
                throttle_time_ms: 0,
                tag_buffer: 0,
            })
        };
        Self {
            size: 0,
            correlation_id,
            hdr_ver: 0,
            body,
        }
    }

    pub fn new_describe_topic_partitions(
        correlation_id: u32,
        topics: Vec<Topic>,
    ) -> Self {
        let desc_body =
            //DescribeTopicPartitionsRespBody::new(vec![Topic::new(topic_err_code, topic_name, topic_uuid, partitions)]);
            DescribeTopicPartitionsRespBody::new(topics);
        let body = RespBody::DescribeTopicPartitions(desc_body);
        Self {
            size: 0,
            correlation_id,
            hdr_ver: 1,
            body,
        }
    }

    pub fn new_fetch(
        correlation_id: u32,
        error_code: u16,
        topic_uuids_errs_ondisks: Vec<(Vec<u8>, u16, Vec<u8>)>,
    ) -> Self {
        let fetch_responses = topic_uuids_errs_ondisks.into_iter()
            .map(|(topic_uuid, err, on_disk)| FetchResponse::new(topic_uuid, 0, err, on_disk)) //100=>Unknown topic
            .collect::<Vec<FetchResponse>>();

        info!("n-fetch-responses: {}", fetch_responses.len());
        let fetch_body = FetchRespBody{
            error_code, 
            throttle_time_ms: 0, 
            session_id: 0, 
            fetch_responses
        };
        let body = RespBody::Fetch(fetch_body);
        Self {
            size: 0,
            correlation_id,
            hdr_ver: 1,
            body
        }
    }

    pub fn new_produce_err(correlation_id: u32, name: &str, index: i32, err_code: u16) -> Self {
        let size = 0;
        let body = RespBody::Produce(ProduceRespBody::new_err_resp_body(name, index, err_code)); 
        Self {
            size,
            correlation_id,
            hdr_ver: 1,
            body
        }
    }

    pub fn new_produce(correlation_id: u32, topics_indices: Vec<(String, Vec<i32>)>) -> Self {
        let size = 0;
        let body = RespBody::Produce(ProduceRespBody::new_resp_body(topics_indices)); 
        Self {
            size,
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
            body,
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
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let rbytes = self.to_bytes();
        let sz_bytes = rbytes.get(0..4).ok_or(std::fmt::Error {})?;
        let _ = writeln!(f, "{sz_bytes:?}\t//message size: {}", self.size);

        let corr_bytes = rbytes.get(4..8).ok_or(std::fmt::Error {})?;
        let _ = writeln!(
            f,
            "{corr_bytes:?}\t//correlation_id: {}",
            self.correlation_id
        );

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

#[derive(Debug)]
pub enum RespBody {
    ApiVer(ApiVerRespBody),
    DescribeTopicPartitions(DescribeTopicPartitionsRespBody),
    Fetch(FetchRespBody),
    Produce(ProduceRespBody),
    Other(OtherRespBody),
}

impl RespBody {
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        match self {
            RespBody::ApiVer(b) => {
                b.to_bytes(write_to);
            }
            RespBody::DescribeTopicPartitions(b) => {
                b.to_bytes(write_to);
            }
            RespBody::Fetch(b) => { b.to_bytes(write_to); },
            RespBody::Produce(b) => { b.to_bytes(write_to); },
            RespBody::Other(b) => {
                b.to_bytes(write_to);
            }
        }
    }
}

impl Display for RespBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RespBody::ApiVer(b) => write!(f, "{b}"),
            RespBody::DescribeTopicPartitions(b) => {
                write!(f, "{b}")
            },
            RespBody::Fetch(b) => write!(f, "{b}"),
            RespBody::Produce(b) => write!(f, "{b:?}"),
            RespBody::Other(b) => write!(f, "{b}"),
        }
    }
}

#[derive(Debug)]
pub struct ApiVerRespBody {
    pub error_code: u16,
    pub api_keys: Vec<ApiKey>,
    pub throttle_time_ms: u32,
    pub tag_buffer: u8,
}

impl Display for ApiVerRespBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut body_bytes = Vec::<u8>::new();
        self.to_bytes(&mut body_bytes);

        let mut start = 0;
        let mut end = 2;
        let tmp_bytes = body_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(f, "{tmp_bytes:?}\t\t//error code: {}", self.error_code);

        start = end;
        end += 1;
        let tmp_bytes = body_bytes.get(start..end).ok_or(std::fmt::Error)?;
        let _ = writeln!(
            f,
            "{tmp_bytes:?}\t\t\t//api_keys array length: {}",
            self.api_keys.len()
        );

        for k in &self.api_keys {
            let _ = write!(f, "{k}");
        }
        end += 7 * self.api_keys.len();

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
        let _ = write_to.write(&len.to_be_bytes());
        for key in &self.api_keys {
            key.to_bytes(write_to);
        }

        let _ = write_to.write(&self.throttle_time_ms.to_be_bytes());
        let _ = write_to.write(&self.tag_buffer.to_be_bytes());
    }
}

#[derive(Debug)]
pub struct DescribeTopicPartitionsRespBody {
    pub throttle_time_ms: u32,
    pub topics: Vec<Topic>,
}

impl DescribeTopicPartitionsRespBody {
    fn new(
        topics: Vec<Topic>,
        /*
        topic_err_code: u16, 
        topic_name: &str, 
        topic_uuid: Vec<u8>, 
        partitions: Vec<PartitionRecord>
        */
        ) -> Self {
        let throttle_time_ms = 0;
       // let topics = vec![Topic::new(topic_err_code, topic_name, topic_uuid, partitions)];
        Self {
            throttle_time_ms,
            topics,
        }
    }

    #[named]
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        //info!("{}:{}: write_to: {write_to:?}", type_name::<Self>(), function_name!());
        let _ = write_to.write(&self.throttle_time_ms.to_be_bytes());

        let len = self.topics.len() as u8 + 1;
        //println!("topics-len: {len}");
        let _ = write_to.write(&len.to_be_bytes());
        for t in &self.topics {
            t.to_bytes(write_to);
        }

        let next_cursor = -1_i8;
        let _ = write_to.write(&next_cursor.to_be_bytes());

        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());
        //info!("{}: write_to: {write_to:?}", function_name!());
    }
}

impl Display for DescribeTopicPartitionsRespBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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

#[derive(Debug)]
pub struct OtherRespBody {
    pub error_code: u16,
}

impl OtherRespBody {
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.error_code.to_be_bytes());
    }
}

impl Display for OtherRespBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OtherRespBody(error_code: {})", self.error_code)
    }
}

#[derive(Debug)]
pub struct FetchRespBody {
    pub error_code: u16,
    pub throttle_time_ms: u32,
    pub session_id: u32,
    pub fetch_responses: Vec<FetchResponse>,
}

impl FetchRespBody {
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.error_code.to_be_bytes());
        let _ = write_to.write(&self.throttle_time_ms.to_be_bytes());
        let _ = write_to.write(&self.session_id.to_be_bytes());
        let length = self.fetch_responses.len() as u8 + 1;
        info!("n-responses+1: {length}");
        let _ = write_to.write(&length.to_be_bytes());
        for fresponse in self.fetch_responses.iter() {
            fresponse.to_bytes(write_to);
        }
        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());
    }
}

impl Display for FetchRespBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FetchRespBody(error_code: {}, throttle: {}, session_id: {})", 
            self.error_code, self.throttle_time_ms, self.session_id)
    }
}

#[derive(Debug, Clone)]
pub struct FetchResponse {
    topic_uuid: Vec<u8>,
    partitions: Vec<FRPartition>,
}

impl FetchResponse {
    fn new(topic_uuid: Vec<u8>, partition_index: u32, err_code: u16, on_disk: Vec<u8>) -> Self {
        let partitions = vec![FRPartition::new(partition_index, err_code, on_disk)];
        Self {
            topic_uuid,
            partitions
        }
    }

    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        write_to.write(&self.topic_uuid);

        let len= self.partitions.len() as u8 + 1;

        write_to.write(&len.to_be_bytes());
        for frp in self.partitions.iter() {
            frp.to_bytes(write_to);
        }

        let tag = 0_u32;
        write_to.write(&tag.to_be_bytes());

    }
}

#[derive(Debug, Clone)]
struct FRPartition {
    partition_index: u32,
    err_code: u16,
    high_watermark: u64,
    last_stable_offset: u64,
    log_start_offset: u64,
    aborted_transactions: Vec<(u64, u64)>,
    preferred_read_replica: u32,
    records: Vec<u8>, //COMPACT_NULLABLE_BYTES
}

impl FRPartition {
    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.partition_index.to_be_bytes());
        let _ = write_to.write(&self.err_code.to_be_bytes());
        let _ = write_to.write(&self.high_watermark.to_be_bytes());
        let _ = write_to.write(&self.last_stable_offset.to_be_bytes());
        let _ = write_to.write(&self.log_start_offset.to_be_bytes());
        let len = self.aborted_transactions.len() as u8;
        let _ = write_to.write(&len.to_be_bytes());
        for at in self.aborted_transactions.iter() {
            let _ = write_to.write(&at.0.to_be_bytes());
            let _ = write_to.write(&at.1.to_be_bytes());
        }
        let _ = write_to.write(&self.preferred_read_replica.to_be_bytes());
        let len = self.records.len() as u8 + 1;
        let mut len_buf = [0_u8; 2];
        let len_buf_02 = u8_varint_encode(len, &mut len_buf);
        let _ = write_to.write(len_buf_02);
        info!("records-len: {len}");
        for r in self.records.iter() {
            let _ = write_to.write(&r.to_be_bytes());
        }
    }

    fn new(partition_index: u32, err_code: u16, on_disk: Vec<u8>) -> Self {
        Self {
            partition_index,
            err_code, 
            high_watermark: 0, 
            last_stable_offset: 0,
            log_start_offset: 0,
            aborted_transactions: Vec::new(), 
            preferred_read_replica: 0,
            records: on_disk,
        }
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
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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

#[derive(Debug)]
pub struct Topic {
    err_code: u16,
    pub name: String,
    id: Vec<u8>,
    is_internal: bool,
    partitions: Vec<Partition>,
    operations: u32,
}

impl Topic {
    pub fn new(
        topic_err_code: u16, 
        topic_name: &str, 
        topic_uuid: Vec<u8>, 
        partition_records: Vec<PartitionRecord>
        ) -> Self {

        let partitions = partition_records.into_iter()
            .map(|record| Partition::from(record))
            .collect::<Vec<Partition>>();

        Self {
            err_code: topic_err_code,
            name: topic_name.to_string(),
            id: topic_uuid,
            is_internal: false,
            partitions,
            operations: 0,
        }
    }

    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        //info!("response-topic: {self:?}");
        //info!("response-topic-bytes: {write_to:?}");
        let _ = write_to.write(&self.err_code.to_be_bytes());

        let len = self.name.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        let _ = write_to.write(self.name.as_bytes());

        let _ = write_to.write(&self.id);
        let _ = write_to.write(&(self.is_internal as u8).to_be_bytes());

        let mut len = self.partitions.len() as u8 + 1;
        //len = 1_u8;
        //info!("partition-array-len: {len}");
        let _ = write_to.write(&len.to_be_bytes());
        for p in self.partitions.iter() {
            p.to_bytes(write_to);
        }

        let _ = write_to.write(&self.operations.to_be_bytes());

        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());
        //info!("response-topic-bytes: {write_to:?}");
    }
}

impl Display for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "topic-display-not-impl")
    }
}

#[derive(Debug)]
struct Partition {
    err_code: u16,
    partition_index: u32,
    leader_id: u32,
    leader_epoch: u32,
    replica_nodes: Vec<u32>,
    isr_nodes: Vec<u32>,
    eligible_leader_replicas: Vec<u32>,
    last_known_esr: Vec<u32>,
    offline_replicas: Vec<u32>,
}

impl From<PartitionRecord> for Partition {
    fn from(record: PartitionRecord) -> Self {
        Self {
            err_code: 0,
            partition_index: record.partition_id,
            leader_id: record.leader,
            leader_epoch: record.leader_epoch,
            replica_nodes: record.replica_array,
            isr_nodes: record.in_sync_replica_array,
            eligible_leader_replicas: Vec::new(),
            last_known_esr: Vec::new(),
            offline_replicas: Vec::new(),
        }
    }

}

impl Partition {
    fn new() -> Self {
        Self {
            err_code: 0,
            partition_index: 0,
            leader_id: 1,
            leader_epoch: 0,
            replica_nodes: vec![1_u32],
            isr_nodes: vec![1_u32],
            eligible_leader_replicas: Vec::new(),
            last_known_esr: Vec::new(),
            offline_replicas: Vec::new(),
        }
    }

    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.err_code.to_be_bytes());
        let _ = write_to.write(&self.partition_index.to_be_bytes());
        let _ = write_to.write(&self.leader_id.to_be_bytes());
        let _ = write_to.write(&self.leader_epoch.to_be_bytes());

        let len = self.replica_nodes.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        for rnode in self.replica_nodes.iter() {
            let _ = write_to.write(&rnode.to_be_bytes());
        }

        let len = self.isr_nodes.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        for inode in self.isr_nodes.iter() {
            let _ = write_to.write(&inode.to_be_bytes());
        }

        let len = self.eligible_leader_replicas.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        for rnode in self.eligible_leader_replicas.iter() {
            let _ = write_to.write(&rnode.to_be_bytes());
        }

        let len = self.last_known_esr.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        for rnode in self.last_known_esr.iter() {
            let _ = write_to.write(&rnode.to_be_bytes());
        }

        let len = self.offline_replicas.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        for rnode in self.offline_replicas.iter() {
            let _ = write_to.write(&rnode.to_be_bytes());
        }

        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());
    }
}

#[derive(Debug)]
pub struct ProduceRespBody {
    topics: Vec<ProduceTopic>,  //COMPACT_ARRAY
    throttle_time_ms: u32,
}

impl ProduceRespBody {
    fn new_err_resp_body(name: &str, index: i32, err_code: u16) -> Self {
        Self {
            topics: vec![
                ProduceTopic::new_err_topic(name, index, err_code)],
            throttle_time_ms: 0,
        }
    }

    fn new_resp_body(topics_indices: Vec<(String, Vec<i32>)>) -> Self {
        let topics = topics_indices.iter()
            .map(|topic_indices| ProduceTopic::new_topic
                (&topic_indices.0, topic_indices.1.clone()))
            .collect::<Vec<ProduceTopic>>();
        Self {
            topics,
            throttle_time_ms: 0,
        }
    }

    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let len = self.topics.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        for t in self.topics.iter() {
            t.to_bytes(write_to);
        }

        let _ = write_to.write(&self.throttle_time_ms.to_be_bytes());
        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());
    }
}

#[derive(Debug)]
struct ProduceTopic {
    name: String, //COMPACT_STRING
    partitions: Vec<ProducePartition>, //COMPACT_ARRAY
}

impl ProduceTopic {
    fn new_err_topic(name: &str, partition_index: i32, err_code: u16) -> Self {
        Self {
            name: name.to_string(),
            partitions: vec![
                ProducePartition::new_err_partition(partition_index, err_code)]
        }
    }

    fn new_topic(name: &str, partition_indices: Vec<i32>) -> Self {
        let partitions = partition_indices.iter()
            .map(|index| ProducePartition::new_partition(*index))
            .collect::<Vec<ProducePartition>>();

        Self {
            name: name.to_string(),
            partitions,
            /*
            partitions: vec![
                ProducePartition::new_partition(partition_index)]
            */
        }
    }

    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let len = self.name.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        info!("topic-name-len: {}", len);
        let _ = write_to.write(self.name.as_bytes());

        let len = self.partitions.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        for p in self.partitions.iter() {
            p.to_bytes(write_to);
        }
        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());

    }
}

#[derive(Debug)]
struct ProducePartition {
    partition_index: i32,
    err_code: u16,
    base_offset: i64,
    log_append_time: i64,
    log_start_offset: i64,
    record_err_codes: Vec<u16>, //COMPACT_ARRAY
    err_message: String, //COMPACT_NULLABLE_STRING
}

impl ProducePartition {
    fn new_err_partition(partition_index: i32, err_code: u16) -> Self {
        Self {
            partition_index,
            err_code,
            base_offset: -1,
            log_append_time: -1,
            log_start_offset: -1,
            record_err_codes: Vec::new(),
            err_message: String::new(),
        }
    }

    fn new_partition(partition_index: i32) -> Self {
        Self {
            partition_index,
            err_code: 0,
            base_offset: 0,
            log_append_time: -1,
            log_start_offset: 0,
            record_err_codes: Vec::new(),
            err_message: String::new(),
        }
    }

    fn to_bytes(&self, write_to: &mut Vec<u8>) {
        let _ = write_to.write(&self.partition_index.to_be_bytes());
        let _ = write_to.write(&self.err_code.to_be_bytes());
        let _ = write_to.write(&self.base_offset.to_be_bytes());
        let _ = write_to.write(&self.log_append_time.to_be_bytes());
        let _ = write_to.write(&self.log_start_offset.to_be_bytes());
        let len = self.record_err_codes.len() as u8 + 1;
        let _ = write_to.write(&len.to_be_bytes());
        for e in self.record_err_codes.iter() {
            let _ = write_to.write(&e.to_be_bytes());
        }

        let len = self.err_message.len() as u8;
        let _  = write_to.write(&len.to_be_bytes());
        let _ = write_to.write(&self.err_message.as_bytes());

        let tag = 0_u8;
        let _ = write_to.write(&tag.to_be_bytes());
    }
}

//#[derive(Debug)]
//struct Partition {} /* TODO */
