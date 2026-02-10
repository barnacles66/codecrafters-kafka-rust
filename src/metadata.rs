//#![warn(missing_debug_implementations, rust_2018_idioms, missing_docs)]
#![warn(rust_2018_idioms, missing_debug_implementations)]
//#![allow(unused)]



use std::io::{Read, Cursor};


use std::fs::OpenOptions;

use log::{trace, error};


use chrono::DateTime;

use zigzag::ZigZagDecode;

use function_name::named;

use crate::read_traits::ReadInt;




#[derive(Debug, Clone)]
pub struct RecordBatch {
    pub base_offset: i64,
    pub batch_length: u32,
    pub partition_leader_epoch: u32,
    pub magic_byte: u8,
    pub crc: i32,
    pub attributes: u16,
    pub last_offset_delta: u32,
    pub base_timestamp: u64,
    pub max_timestamp: u64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records_length: u32,

    pub records: Vec<Record>,
}

impl RecordBatch {
    pub fn from_stream(cursor: &mut Cursor<Vec<u8>>) -> Option<Self> {
        trace!("### RecordBatch ###");
        let base_offset  = cursor.read_i64()?;
        trace!("Base offset: {}", base_offset);

        let batch_length = cursor.read_u32()?;
        trace!("Batch length: {}", batch_length);

        let partition_leader_epoch = cursor.read_u32()?;
        trace!("Partition leader epoch: {}", partition_leader_epoch);

        let magic_byte = cursor.read_u8()?;
        trace!("Magic byte: {}", magic_byte);

        let crc = cursor.read_i32()?;
        trace!("CRC: {}", crc);

        let attributes = cursor.read_u16()?;
        trace!("Attributes: {attributes:016b}");

        let last_offset_delta = cursor.read_u32()?;
        trace!("Last offset delta: {last_offset_delta}");

        let base_timestamp = cursor.read_u64()?;
        let Some(dt_time) = DateTime::from_timestamp_millis(base_timestamp as i64) else {
            error!("Invalid timestamp");
            return None;
        };
        trace!("Base timestamp: {dt_time}");

        let max_timestamp = cursor.read_u64()?;
        let Some(dt_time) = DateTime::from_timestamp_millis(max_timestamp as i64) else {
            error!("Invalid timestamp");
            return None;
        };
        trace!("Max timestamp: {dt_time}");

        let producer_id = cursor.read_i64()?;
        trace!("Producer ID: {producer_id}");

        let producer_epoch = cursor.read_i16()?;
        trace!("Producer Epoch: {producer_epoch}");

        let base_sequence = cursor.read_i32()?;
        trace!("Base sequence: {base_sequence}");

        let records_length = cursor.read_u32()?;
        trace!("Records length: {records_length}");

        let mut records = Vec::new();
        for _ in 0..records_length {
            let record = Record::from_stream(cursor)?;
            records.push(record);
        }


        Some(Self {
            base_offset,
            batch_length,
            partition_leader_epoch,
            magic_byte,
            crc,
            attributes,
            last_offset_delta,
            base_timestamp,
            max_timestamp,
            producer_id,
            producer_epoch,
            base_sequence,
            records_length,

            records,
        })

    }

}

#[derive(Debug, Clone)]
pub struct Record {
    pub length: u8,
    pub attributes: u8,
    pub timestamp_delta: i8,
    pub offset_delta: i8,
    pub key_length: i8,
    pub value_length: i8,
    pub header_array_count: u8,
    
    pub kafka_record: KafkaRecord,
}

impl Record {
    #[named]
    fn from_stream(cursor: &mut Cursor<Vec<u8>>) -> Option<Self> {
        trace!("{}: ### Record ###", function_name!());
        let length = cursor.read_u8()?;
        trace!("Length: {length}");

        let attributes = cursor.read_u8()?;
        trace!("Attributes: {attributes}");

        let timestamp_delta = cursor.read_i8()?;
        trace!("Timestamp delta: {timestamp_delta}");

        let offset_delta = cursor.read_i8()?;
        trace!("Offset delta: {offset_delta}");

        let key_length = cursor.read_u8()?;
        let key_length = key_length.zigzag_decode();
        trace!("Key length: {key_length}");

        if key_length > 0 {
            let mut key = vec![0_u8; key_length as usize];
            if let Err(e) = cursor.read_exact(&mut key) {
                error!("Failed to read key of length: {key_length}: {e}");
                return None;
            }
        }

        let value_length = cursor.read_u8()?;
        let value_length = value_length.zigzag_decode();
        trace!("Value length: {value_length}");
        let pos = cursor.position();
        let after_value = pos + value_length as u64;

        let krecord = KafkaRecord::from_stream(cursor, after_value)?;
        /*
        // Value parsing 
        let frame_version = cursor.read_u8()?;
        let record_type = cursor.read_u8()?;
        let krecord = match record_type {
            3 => { // PartitionRecord 
                cursor.set_position(after_value);
                KafkaRecord::Unknown
            },
            12 => { //FeatureLevel record 
                let version = cursor.read_u8()?;
                trace!("Value length: {value_length}");

                let name_length = cursor.read_u8()? - 1;
                if name_length > 100 {
                    error!("Name length is too long: {name_length}");
                    return None;
                }
                let mut name = vec![0_u8; name_length as usize];
                if let Err(e) = cursor.read_exact(&mut name) {
                    error!("Failed to read name of length: {name_length}");
                    return None;
                }
                let name = match String::from_utf8(name) {
                    Ok(n) => n,
                    Err(e) => {
                        println!("Failed to parse name as utf8: {e}");
                        return None;
                    }
                };
                let feature_level = cursor.read_u16()?;

                let tagged_fields_count = cursor.read_u8()?;
                if tagged_fields_count > 0 {
                    error!("Unhandled: tagged_fields_count = {tagged_fields_count}");
                    cursor.set_position(after_value);
                }
                KafkaRecord::FeatureLevel(FeatureLevelRecord {
                    version, 
                    name, 
                    feature_level
                })
            },
            _ => {
                cursor.set_position(after_value);
                KafkaRecord::Unknown
            },
        };
        */

        /*
        if value_length > 0 {
            let mut value = vec![0_u8; value_length as usize];
            if let Err(e) = cursor.read_exact(&mut value) {
                error!("Failed to read key of length: {key_length}");
                return None;
            }
        }
        */

        let header_array_count = cursor.read_u8()?;
        trace!("Header array count: {header_array_count}");

        Some(Self {
            length,
            attributes,
            timestamp_delta,
            offset_delta,
            key_length,
            value_length,
            header_array_count,
            kafka_record: krecord,
        })
    }
}

#[derive(Debug, Clone)]
pub enum KafkaRecord {
    FeatureLevel(FeatureLevelRecord),
    Topic(TopicRecord),
    Partition(PartitionRecord),
    Unknown
}

impl KafkaRecord {
    fn from_stream(cursor: &mut Cursor<Vec<u8>>, after_value: u64) -> Option<Self> {
        let _version = cursor.read_u8()?;
        let record_type = cursor.read_u8()?;
        //info!("{:?}: kafka-record-type: {record_type}", std::thread::current().id());
        match record_type {
            2 => { /* TopicRecord */
                TopicRecord::from_stream(cursor, after_value)
                    .map(|record| KafkaRecord::Topic(record))
            },
            3 => { /* PartitionRecord */
                cursor.set_position(after_value);
                Some(KafkaRecord::Unknown)
            },
            12 => { /* FeatureLevelRecord */
                FeatureLevelRecord::from_stream(cursor, after_value)
                    .map(|record| KafkaRecord::FeatureLevel(record))
            },
            _  => {
                cursor.set_position(after_value);
                Some(KafkaRecord::Unknown)
            },
        }

    }
}

#[derive(Debug, Clone)]
pub struct FeatureLevelRecord {
    pub version: u8,
    pub name: String,
    pub feature_level: u16,
}

impl FeatureLevelRecord {
    fn from_stream(cursor: &mut Cursor<Vec<u8>>, after_value: u64) -> Option<Self> {
        let version = cursor.read_u8()?;

        let name_length = cursor.read_u8()? - 1;
        if name_length > 100 {
            error!("Name length is too long: {name_length}");
            return None;
        }

        let mut name = vec![0_u8; name_length as usize];
        if let Err(e) = cursor.read_exact(&mut name) {
            error!("Failed to read name of length: {name_length}: {e}");
            return None;
        }
        let name = match String::from_utf8(name) {
            Ok(n) => n,
            Err(e) => {
                println!("Failed to parse name as utf8: {e}");
                return None;
            }
        };
        let feature_level = cursor.read_u16()?;

        let tagged_fields_count = cursor.read_u8()?;
        if tagged_fields_count > 0 {
            error!("Unhandled: tagged_fields_count = {tagged_fields_count}");
            cursor.set_position(after_value);
        }
        Some(Self {
            version, 
            name, 
            feature_level
        })
    }
}

#[derive(Debug, Clone)]
pub struct TopicRecord {
    pub name: String,
    pub topic_uuid: Vec<u8>,
}

impl TopicRecord {
    fn from_stream(cursor: &mut Cursor<Vec<u8>>, after_value: u64) -> Option<Self> {
        let _version = cursor.read_u8()?;
        let length = cursor.read_u8()? - 1;
        let mut name = vec![0_u8; length as usize];
        if let Err(e) = cursor.read_exact(&mut name) {
            error!("Failed to read name of length: {length}: {e}");
            return None;
        }
        let name = match String::from_utf8(name) {
            Ok(n) => n,
            Err(e) => {
                println!("Failed to parse name as utf8: {e}");
                return None;
            }
        };

        let mut topic_uuid = vec![0_u8;16];
        if let Err(e) = cursor.read_exact(&mut topic_uuid) {
            error!("Failed to read topic_uiid: {e}");
            return None;
        }

        let tagged_fields_count = cursor.read_u8()?;
        if tagged_fields_count != 0 {
            error!("Unhandled: tagged_fields_count is not zero. It's {tagged_fields_count}");
            cursor.set_position(after_value);
        }
        Some(Self {
            name,
            topic_uuid,
        })
    }
}

#[allow(unused)]
#[derive(Debug, Clone)]
pub struct PartitionRecord {
    partition_id: u32,
    topic_uuid: Vec<u8>,
    replica_array: Vec<u32>,
    in_sync_replica_array: Vec<u32>,
    removing_replica_array: Vec<u32>,
    adding_replica_array: Vec<u32>,
    leader: u32,
    leader_epoch: u32,
    partition_epoch: u32,
    dir_array: Vec<Vec<u8>>,
}

impl PartitionRecord {
    #[allow(unused)]
    fn from_stream(cursor: &mut Cursor<Vec<u8>>, after_value: u64) -> Option<Self> {
        let _version = cursor.read_u8()?;
        let partition_id = cursor.read_u32()?;
        let mut topic_uuid = vec![0_u8; 16];
        if let Err(e) = cursor.read_exact(&mut topic_uuid) {
            error!("Failed to read topic uuid from the cursor: {e}");
            return None;
        }

        let replica_array_length = cursor.read_u8()? - 1;
        let mut replica_array = Vec::new();
        for _ in 0..replica_array_length {
            let id = cursor.read_u32()?;
            replica_array.push(id);
        }

        let in_sync_replica_array_length = cursor.read_u8()? - 1;
        let mut in_sync_replica_array = Vec::new();
        for _ in 0..in_sync_replica_array_length {
            let id = cursor.read_u32()?;
            in_sync_replica_array.push(id);
        }

        let removing_replica_array_length = cursor.read_u8()? - 1;
        let mut removing_replica_array = Vec::new();
        for _ in 0..removing_replica_array_length {
            let id = cursor.read_u32()?;
            removing_replica_array.push(id);
        }

        let adding_replica_array_length = cursor.read_u8()? - 1;
        let mut adding_replica_array = Vec::new();
        for _ in 0..adding_replica_array_length {
            let id = cursor.read_u32()?;
            adding_replica_array.push(id);
        }

        let leader = cursor.read_u32()?;
        let leader_epoch = cursor.read_u32()?;
        let partition_epoch = cursor.read_u32()?;

        let dir_array_length = cursor.read_u8()? - 1;
        let mut dir_array = Vec::new();
        for _ in 0..dir_array_length {
            let mut dir_uuid = vec![0_u8; 16];
            if let Err(e) = cursor.read_exact(&mut dir_uuid) {
                error!("Error while reading dir uuid: {e}");
                return None;
            }
            dir_array.push(dir_uuid);
        }

        let tagged_fields_count = cursor.read_u8()?;
        if 0 != tagged_fields_count {
            error!("tagged_fields_count is not zero.");
            cursor.set_position(after_value);
        }

        Some(Self {
            partition_id,
            topic_uuid,
            replica_array,
            in_sync_replica_array,
            removing_replica_array,
            adding_replica_array,
            leader,
            leader_epoch,
            partition_epoch,
            dir_array,
        })

    }
}

pub fn read_bin_file(file_name: &str) -> Option<Vec<u8>> {
    let mut f = match OpenOptions::new()
                .read(true)
                .open(file_name) {
        Ok(f) => f,
        Err(e) => {
            println!("Failed to open {file_name}: {e}");
            return None;
        },
    };
    let mut buf = Vec::<u8>::new();
    if let Err(e) = f.read_to_end(&mut buf) {
        println!("Failed to read contents of {file_name}: {e}");
        return None;
    }


    Some(buf)

        /*
    let contents = [
        //record_batch #1
        0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x01, //base_offset
        0x0, 0x0, 0x0, 0x4F,  //batch length
        0x0, 0x0, 0x0, 0x01, //partition_leader_epoch 
        0x02, //magic_byte
        0xB0, 0x69, 0x45, 0x7C, //crc
        0x0, 0x0, //attributes
        0x0, 0x0, 0x0, 0x0, //last_offset_delta
        0x0, 0x0, 0x01, 0x91, 0xE0, 0x5A, 0xF8, 0x18, //base_timestamp
        0x0, 0x0, 0x01, 0x91, 0xE0, 0x5A, 0xF8, 0x18, //max_timestamp
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, //producer_id
        0xFF, 0xFF, //producer_epoch
        0xFF, 0xFF, 0xFF, 0xFF, //base_sequence
        0x0, 0x0, 0x0, 0x01, //records_length

        //records:
        0x3A, //length
        0x0, //attributes
        0x0, //timestamp_delta
        0x0, //offset_delta
        0x01, //key_length (0x01 signed = -1, empty)
              //empty key
        0x2E, //value_length (0x2E = 23)
        0x01, 0x0C, 0x0, 0x11, 0x6D, 0x65, 0x74, 0x61, 
        0x64, 0x61, 0x74, 0x61, 0x2E, 0x76, 0x65, 0x72, 
        0x73, 0x69, 0x6F, 0x6E, 0x0, 0x14, 0x0,  //value 
        0x0, //header_array_count

        0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x02, 
        0x0, 0x0, 0x0, 0x9C, 0x0, 0x0, 0x0, 0x01, 
        0x02, 0x70, 0x36, 0x49, 0xC3, 0x0,  0x0, 
             
        0x0, 0x0, 0x0, 0x01, 0x0, 0x0, 0x01, 0x91, 
        0xE0, 0x5B, 0x2D, 0x15, 0x0, 0x0, 0x01, 0x91, 0xE0, 0x5B, 0x2D, 0x15, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x0, 0x0, 0x0, 0x02, 0x40, 0x0, 0x0, 0x0, 0x01, 0x34, 0x01, 0x02, 0x0, 0x06, 0x67, 0x72, 0x61, 0x70, 0x65, 0x71, 0xA5, 0x9A, 0x51, 0x89, 0x68, 0x4F, 0x8B, 0x93, 0x7E, 0xC6, 0x55, 0x7E, 0xB1, 0xB2, 0x45, 0x0, 0x0, 0x90, 0x01, 0x0, 0x0, 0x02, 0x01, 0x82, 0x01, 0x01, 0x03, 0x01, 0x0, 0x0, 0x0, 0x0, 0x71, 0xA5, 0x9A, 0x51, 0x89, 0x68, 0x4F, 0x8B, 0x93, 0x7E, 0xC6, 0x55, 0x7E, 0xB1, 0xB2, 0x45, 0x02, 0x0, 0x0, 0x0, 0x01, 0x02, 0x0, 0x0, 0x0, 0x01, 0x01, 0x01, 0x0, 0x0, 0x0, 0x01, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x02, 0x10, 0x0, 0x0, 0x0, 0x0, 0x0, 0x40, 0x0, 0x80, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x01, 0x0, 0x0];

    Some(contents.to_vec())
        */
}


