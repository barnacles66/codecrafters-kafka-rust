#![allow(unused)]
use std::fmt;
use std::fmt::Display;
use std::io::{Cursor, Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::net::{TcpListener, TcpStream};

use std::fs::{OpenOptions, read_dir, create_dir_all};

use log::{error, info, trace};

use chrono::DateTime;

use crate::read_traits::{ReadInt, ReadString};

use crate::request::{ReqBody, Request, ProduceTopic};
use crate::response::Response;
use crate::response::Topic as ResponseTopic;

use crate::metadata::KafkaRecord::Topic;
use crate::metadata::{
    KafkaRecord, PartitionRecord, RecordBatch, TopicRecord, print_hexdump, read_bin_file,
    uuids_to_string
};

fn read_file(file_name: &str) -> Option<String> {
    let mut f = match OpenOptions::new().read(true).open(file_name) {
        Ok(f) => f,
        Err(e) => {
            println!("Failed to open {file_name}");
            return None;
        }
    };
    let mut buf = String::new();
    if let Err(e) = f.read_to_string(&mut buf) {
        println!("Failed to read contents of {file_name}: {e}");
        return None;
    }

    Some(buf)
}

fn log_dir() -> Option<String> {
    let file_arg = std::env::args().nth(1)?;

    let buf = read_file(&file_arg)?;
    info!("Properties file:\n{buf}");

    let log_dir = buf
        .lines()
        .filter(|line| line.starts_with("log.dirs="))
        .filter_map(|line| line.strip_prefix("log.dirs="))
        .map(|dir_value| dir_value.to_string())
        .next();

    log_dir
}

fn list_dir(dir_name: &str) {
    let rdir = match read_dir(dir_name) {
        Ok(rdir) => rdir,
        Err(e) => {
            error!("Failed to read {dir_name}: {e}");
            return;
        }
    };

    info!("ls logdir({dir_name}):");
    rdir.filter_map(|res_dir_entry| res_dir_entry.ok())
        .map(|dir_entry| { 
            if let Ok(mdata) = dir_entry.metadata() {
                if mdata.is_dir() {
                    list_dir(&dir_entry.path().to_string_lossy())
                }
            }
            dir_entry.path()
        })
        .for_each(|path| info!("{path:?}"));

}

#[derive(Debug)]
pub struct KafkaListener {
    pub sock_addr: SocketAddr,
    pub listener: TcpListener,
}

impl KafkaListener {
    pub fn new<A>(addr: A) -> Option<Self>
    where
        A: ToSocketAddrs + std::fmt::Debug,
    {
        let sock_addr = addr.to_socket_addrs().ok()?.next()?;

        let listener = match TcpListener::bind(sock_addr) {
            Ok(l) => l,
            Err(e) => {
                error!("Failed to bind to {:?}: {e}", sock_addr);
                return None;
            }
        };

        Some(Self {
            sock_addr,
            listener,
        })
    }

    fn read_metadata(&self) -> Option<(Vec<u8>, Vec<RecordBatch>)> {
        let logdir = log_dir()?;

        list_dir(&logdir);

        let log_file_name = format!("{logdir}/__cluster_metadata-0/00000000000000000000.log");

        let Some(contents) = read_bin_file(&log_file_name) else {
            error!("Failed to read the metadata file");
            return None;
        };

        let mut cursor = Cursor::new(contents.clone());

        let mut record_batches = Vec::new();
        loop {
            let record_batch = match RecordBatch::from_stream(&mut cursor) {
                Some(b) => b,
                None => break,
            };
            record_batches.push(record_batch);
        }
        //TODO: Check if cursor is empty. how: read a u8. if it works, it's not empty.

        record_batches
            .iter()
            .for_each(|b| info!("{:?}: Batch: {b:?}\n", std::thread::current().id()));

        Some((contents, record_batches))
    }

    pub fn start(&self) {
        info!("Listening on {}", self.sock_addr);
        let mut handles = Vec::new();
        let mut handles_reinsert = Vec::new();

        let (contents, record_batches) = match self.read_metadata() {
            Some((c, rb)) => (c, rb),
            None => (Vec::new(), Vec::new()),
        };


        for tcp_stream_res in self.listener.incoming() {
            info!("Received a new connection: {tcp_stream_res:?}");
            let tcp_stream = match tcp_stream_res {
                Ok(stream) => stream,
                Err(e) => {
                    error!("error: {e}");
                    continue;
                }
            };

            let contents = contents.clone();
            let record_batches = record_batches.clone();

            let th = std::thread::spawn(move || {
                let server = KafkaServer {
                    contents,
                    record_batches,
                };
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

#[derive(Debug)]
pub struct KafkaServer {
    contents: Vec<u8>,
    record_batches: Vec<RecordBatch>,
}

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
        print_hexdump(&self.contents, "Contents");

        let ReqBody::DescribeTopicPartitions(desc_body) = &req.body else {
            return None;
        };

        let mut topics = desc_body.topics.iter()
            .map(|topic_name| {
                let (err_code, topic_uuid) = self.err_uuid(topic_name);
                let partitions = self.partitions(&topic_uuid);
                ResponseTopic::new(err_code, topic_name, topic_uuid, partitions)
            })
            .collect::<Vec<ResponseTopic>>();

        topics.sort_by_key(|topic| topic.name.clone());

        let id = req.header.correlation_id;
        
        let response = Response::new_describe_topic_partitions(id, topics);

        Some(response)
    }

    pub fn fetch(&self, req: &Request) -> Option<Response> {
        let ReqBody::Fetch(fetch_body) = &req.body else {
            return None;
        };

        let uuids_errs_on_disks = self.uuids_errs_on_disks(&fetch_body.topics);

        let response = Response::new_fetch(
            req.header.correlation_id, 
            0, 
            uuids_errs_on_disks);

        Some(response)
    }

    /*
    pub fn produce(&self, req: &Request) -> Option<Response> {
        let ReqBody::Produce(produce_body) = &req.body else {
            return None;
        };

        let Some(topic) = produce_body.topics.first() else {
            error!("Request doesn't have any topics. Dropping connection.");
            return None;
        };

        let req_topic_name = &topic.name;
        let Some(partition) = topic.partitions.first() else {
            error!("Request doesn't have any partition. Dropping connection.");
            return None;
        };
        let index = partition.index;
        let record_batch_bytes = &partition.record_batch_bytes;

        let (mut err_code, topic_uuid) = self.err_uuid(req_topic_name);
        if err_code == 0 {
            let partitions = self.partitions(&topic_uuid);
            match partitions.first() {
                Some(partition) => {
                    if partition.partition_id != index {
                        err_code = 3;
                    }
                },
                None => {
                    err_code = 3;
                }
            }
        }

        let response;
        if err_code == 0 {
            let logdir =  log_dir().unwrap_or("/tmp/k".into());
            let log_dir_02 = format!("{logdir}/{req_topic_name}-{index}");
            if let Err(e) = create_dir_all(&log_dir_02) {
                error!("Failed to create directory: {log_dir_02}");
                return None;
            }

            let file_name = format!("{log_dir_02}/00000000000000000000.log");
            let mut f = match OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&file_name) {
                Ok(f) => f,
                Err(e) => {
                    error!("Failed to create log file: {log_dir_02}/{file_name}: {e}");
                    return None;
                }
            };

            if let Err(e) = f.write_all(record_batch_bytes) {
                error!("Got error while writing to the recordbatch to the log file: {e}");
            }
            f.flush();

            response = Response::new_produce(req.header.correlation_id, req_topic_name, index as i32);
        } else {
            response = Response::new_produce_err(req.header.correlation_id, req_topic_name, index as i32, 3);
        }

        Some(response)
    }
    */

    pub fn produce(&self, req: &Request) -> Option<Response> {
        let ReqBody::Produce(produce_body) = &req.body else {
            return None;
        };

        let mut topic_indices = Vec::new();

        info!("produce(): n-topics:{}", produce_body.topics.len());

        for topic in produce_body.topics.iter() {
            let req_topic_name = &topic.name;
            let mut indices = Vec::new();
            for partition in topic.partitions.iter() {
                let index = partition.index as i32;
                let record_batch_bytes = &partition.record_batch_bytes;

                let (mut err_code, topic_uuid) = self.err_uuid(req_topic_name);
                if err_code != 0 {
                    error!("Failed to find topic_name: {req_topic_name}. returning error response");
                    return Some(Response::new_produce_err
                        (req.header.correlation_id, req_topic_name, index as i32, 3));
                }

                let partitions = self.partitions(&topic_uuid);
                let found = partitions
                    .iter()
                    .find(|p| { 
                        info!("p.partition_id: {}, index: {}", p.partition_id, index as u32);
                        p.partition_id == index as u32
                    })
                    .is_some();

                if !found {
                    error!("Failed to find partition records for topic. Returning error response");
                    return Some(Response::new_produce_err
                        (req.header.correlation_id, req_topic_name, index as i32, 3));
                }

                let logdir =  log_dir().unwrap_or("/tmp/k".into());
                let log_dir_02 = format!("{logdir}/{req_topic_name}-{index}");
                if let Err(e) = create_dir_all(&log_dir_02) {
                    error!("Failed to create directory: {log_dir_02}");
                    return None;
                }

                let file_name = format!("{log_dir_02}/00000000000000000000.log");
                let mut f = match OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&file_name) {
                    Ok(f) => f,
                    Err(e) => {
                        error!("Failed to create log file: {log_dir_02}/{file_name}: {e}");
                        return None;
                    }
                };

                if let Err(e) = f.write_all(record_batch_bytes) {
                    error!("Got error while writing to the recordbatch to the log file: {e}");
                }
                f.flush();

                indices.push(index);
            }
            topic_indices.push((topic.name.clone(), indices));
        }

        info!("topic_indices: {topic_indices:?}");
        let response = Response::new_produce(req.header.correlation_id, topic_indices);
        Some(response)
    }

    fn other(&self, req: &Request) -> Option<Response> {
        let response = Response::new_other(req.header.correlation_id, 0);

        Some(response)
    }

    fn uuids_errs_on_disks(&self, topic_uuids: &Vec<Vec<u8>>) 
    -> Vec<(Vec<u8>, u16, Vec<u8>)>
    {
        let uuids_errs_on_disks = topic_uuids.iter()
            .map(|uuid| {
                let name = self.uuid_to_name(uuid)
                    .unwrap_or(String::new());
                (uuid.clone(), name)
            })
            .map(|(uuid, name)| {
                let log_file = log_dir()
                    .and_then(|dir_name| Some(dir_name + "/" + &name + "-0/00000000000000000000.log"))
                    .unwrap_or(String::new());
                (uuid, name, log_file) 
            })
            .map(|(uuid, name, log_file)| {
                if name.is_empty() {
                    (uuid, 100, Vec::new())
                } else {
                    match read_bin_file(&log_file) {
                        Some(on_disk) => (uuid, 0, on_disk),
                        None => (uuid, 100, Vec::new())
                    }
                }
            })
            .collect::<Vec<(Vec<u8>, u16, Vec<u8>)>>();

        uuids_errs_on_disks 
    }

    fn partitions(&self, topic_uuid: &Vec<u8>) -> Vec<PartitionRecord> {
        self.record_batches
            .iter()
            .map(|batch| batch.records.iter())
            .flatten()
            .map(|record| &record.kafka_record)
            .filter_map(|kafka_record| match kafka_record {
                KafkaRecord::Partition(record) if record.topic_uuid == *topic_uuid => {
                    Some(record.clone())
                }
                _ => None,
            })
            .collect::<Vec<PartitionRecord>>()
    }

    fn uuid_to_name(&self, topic_uuid: &Vec<u8>) -> Option<String> {
        self.record_batches.iter()
            .map(|batch| batch.records.iter())
            .flatten()
            .map(|record| &record.kafka_record)
            .filter_map(|kafka_record| match kafka_record {
                KafkaRecord::Topic(topic_record) => Some(topic_record),
                _ => None,
            })
            .find(|topic_record| topic_record.topic_uuid == *topic_uuid)
            .map(|topic_record| topic_record.name.clone())
    }

    fn is_present(&self, topic_uuid: &Vec<u8>) -> bool {
        self.record_batches
            .iter()
            .map(|batch| batch.records.iter())
            .flatten()
            .map(|record| &record.kafka_record)
            .filter_map(|kafka_record| match kafka_record {
                KafkaRecord::Topic(topic_record) => Some(topic_record),
                _ => None,
            })
            .find(|topic_record| topic_record.topic_uuid == *topic_uuid)
            .is_some()
    }

    fn err_uuid(&self, req_topic_name: &str) -> (u16, Vec<u8>) {
        let topic_record_opt = self
            .record_batches
            .iter()
            .map(|batch| batch.records.iter())
            .flatten()
            .map(|record| &record.kafka_record)
            .filter_map(|kafka_record| match kafka_record {
                KafkaRecord::Topic(topic_record) => Some(topic_record),
                _ => None,
            })
            .find(|topic_record| topic_record.name == req_topic_name);

        let (err_code, topic_uuid) = match topic_record_opt {
            Some(topic_record) => {
                info!("Found topic-record for {req_topic_name} topic.");
                (0, topic_record.topic_uuid.clone())
            }
            None => {
                error!("Didn't find {req_topic_name} topic. Returning an error.");
                (3, vec![0_u8; 16])
            }
        };

        (err_code, topic_uuid)
        //(3, vec![0_u8;16])
    }

    fn run(&self, mut tcp_stream: TcpStream) {
        loop {
            let Some(req) = Request::from_stream(&mut tcp_stream) else {
                error!("Failed to read request from stream.");
                break;
            };
            info!("Read request: {req}");

            let Some(response) = (match req.header.req_api_key {
                18 => self.api_versions(&req),
                75 => self.describe_topic_partitions(&req),
                1 => self.fetch(&req),
                0 => self.produce(&req),
                _ => self.other(&req),
            }) else {
                error!("Failed to create a response. Breaking out of server main loop!");
                break;
            };

            info!("{response}");

            let response_bytes = response.to_bytes();
            if let Err(e) = tcp_stream.write_all(&response_bytes) {
                error!("Failed to write to stream: {e}");
                break;
            }
            info!("Wrote to the TCP stream({tcp_stream:?})");

            print_hexdump(&response_bytes, "Response");
        }
    }
}
