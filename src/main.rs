use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use distributed_kv_store::{kvstore::KVStore, server};

fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().collect();

    let port: u16 = if args.get(1).is_some_and(|arg| arg == "address") {
        args.get(2)
            .map(|p| p.parse().expect("Invalid port number"))
            .unwrap_or(8000)
    } else {
        8000
    };

    let listener = TcpListener::bind(std::format!("127.0.0.1:{port}"))?;
    let store = Arc::new(Mutex::new(KVStore::from([])));

    server::start_server(listener, store)
}
