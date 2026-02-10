//#![warn(missing_debug_implementations, rust_2018_idioms, missing_docs)]
#![warn(missing_debug_implementations, rust_2018_idioms)]

//impl ReadInt for &mut [u8] {}

pub mod request;
pub mod response;
pub mod servers;
pub mod read_traits;
pub mod metadata;

use servers::KafkaListener;


fn main() {
    let mut clog = colog::default_builder();
    clog.filter(None, log::LevelFilter::Info);
    clog.init();
    //colog::init();
    println!("{:?}", std::env::args());
                
    let host_port = "127.0.0.1:9092";

    let Some(listener) = KafkaListener::new(host_port) else {
        return;
    };

    listener.start();
    
}
