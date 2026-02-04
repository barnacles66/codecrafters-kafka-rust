#![allow(unused)]
use std::net::{TcpListener, TcpStream};
use std::fmt::Display;
use std::fmt;
use std::io::{Read, Write, Cursor};
use std::net::{ToSocketAddrs, SocketAddr};

use log::{info, error};

pub trait ReadInt: std::io::Read  {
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

pub trait ReadString: std::io::Read + ReadInt {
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
