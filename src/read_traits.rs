//#![warn(missing_debug_implementations, rust_2018_idioms, missing_docs)]
#![warn(rust_2018_idioms)]
#![allow(unused)]
use std::fmt;
use std::fmt::Display;
use std::io::ErrorKind;
use std::io::{Cursor, Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::net::{TcpListener, TcpStream};

use log::{error, info};

pub trait ReadInt: std::io::Read {
    fn read_u64(&mut self) -> Option<u64> {
        let mut u64_bytes = [0_u8; 8];
        if let Err(e) = self.read_exact(&mut u64_bytes) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!(
                    "Failed to read u64 from TcpStream/Cursor: {e}, {:?}",
                    e.kind()
                );
            }
            return None;
        }
        let u64_num = u64::from_be_bytes(u64_bytes);

        Some(u64_num)
    }

    fn read_i64(&mut self) -> Option<i64> {
        let mut i64_bytes = [0_u8; 8];
        if let Err(e) = self.read_exact(&mut i64_bytes) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!(
                    "Failed to read i64 from TcpStream/Cursor: {e}, {:?}",
                    e.kind()
                );
            }
            return None;
        }
        let i64_num = i64::from_be_bytes(i64_bytes);

        Some(i64_num)
    }

    fn read_i32(&mut self) -> Option<i32> {
        let mut i32_bytes = [0_u8; 4];
        if let Err(e) = self.read_exact(&mut i32_bytes) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!(
                    "Failed to read i32 from TcpStream/Cursor: {e}, {:?}",
                    e.kind()
                );
            }
            return None;
        }
        let i32_num = i32::from_be_bytes(i32_bytes);

        Some(i32_num)
    }

    fn read_u32(&mut self) -> Option<u32> {
        let mut u32_bytes = [0_u8; 4];
        if let Err(e) = self.read_exact(&mut u32_bytes) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!(
                    "Failed to read u32 from TcpStream/Cursor: {e}, {:?}",
                    e.kind()
                );
            }
            return None;
        }
        let u32_num = u32::from_be_bytes(u32_bytes);

        Some(u32_num)
    }

    fn read_i16(&mut self) -> Option<i16> {
        let mut i16_bytes = [0_u8; 2];
        if let Err(e) = self.read_exact(&mut i16_bytes) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!(
                    "Failed to read i16 from TcpStream/Cursor: {e}, {:?}",
                    e.kind()
                );
            }
            return None;
        }
        let i16_num = i16::from_be_bytes(i16_bytes);

        Some(i16_num)
    }

    fn read_u16(&mut self) -> Option<u16> {
        let mut u16_bytes = [0_u8; 2];
        if let Err(e) = self.read_exact(&mut u16_bytes) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!(
                    "Failed to read u16 from TcpStream/Cursor: {e}, {:?}",
                    e.kind()
                );
            }
            return None;
        }
        let u16_num = u16::from_be_bytes(u16_bytes);

        Some(u16_num)
    }

    fn read_i8(&mut self) -> Option<i8> {
        let mut i8_bytes = [0_u8; 1];
        if let Err(e) = self.read_exact(&mut i8_bytes) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!(
                    "Failed to read i8 from TcpStream/Cursor: {e}, {:?}",
                    e.kind()
                );
            }
            return None;
        }
        let i8_num = i8::from_be_bytes(i8_bytes);

        Some(i8_num)
    }

    fn read_u8(&mut self) -> Option<u8> {
        let mut u8_bytes = [0_u8; 1];
        if let Err(e) = self.read_exact(&mut u8_bytes) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!(
                    "Failed to read u8 from TcpStream/Cursor: {e}, {:?}",
                    e.kind()
                );
            }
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
            if e.kind() != ErrorKind::UnexpectedEof {
                error!("Failed to read compact_string: {e}, {:?}", e.kind());
            }
            return None;
        }
        let the_string = match String::from_utf8(buf) {
            Ok(c) => c,
            Err(e) => {
                error!("Received compact_string is not in UTF-8: {e}");
                return None;
            }
        };

        Some(the_string)
    }

    fn read_string(&mut self) -> Option<String> {
        let string_len = self.read_u16()?;

        let mut buf = vec![0_u8; string_len as usize];
        if let Err(e) = self.read_exact(&mut buf) {
            if e.kind() != ErrorKind::UnexpectedEof {
                error!("Failed to read string: {e}, {:?}", e.kind());
            }
            return None;
        }
        let the_string = match String::from_utf8(buf) {
            Ok(c) => c,
            Err(e) => {
                error!("Received string is not in UTF-8: {e}");
                return None;
            }
        };

        Some(the_string)
    }
}

impl ReadInt for TcpStream {}
impl ReadString for TcpStream {}

pub type CursorVec = Cursor<Vec<u8>>;
pub type CursorVecRef<'a> = Cursor<&'a Vec<u8>>;

impl ReadInt for CursorVec {}
impl ReadString for CursorVec {}

impl ReadInt for CursorVecRef<'_> {}
impl ReadString for CursorVecRef<'_> {}
