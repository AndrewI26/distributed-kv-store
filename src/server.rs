use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::kvstore::{KVStore, KVStoreError};

fn handle_client(stream: TcpStream, store: Arc<Mutex<KVStore>>) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);

    loop {
        let mut request = String::new();

        let bytes_read = reader.read_line(&mut request)?;

        // Client disconnected.
        if bytes_read == 0 {
            break;
        }

        let tokens: Vec<&str> = request.split_whitespace().collect();

        let response = {
            let mut store = store.lock().unwrap();

            match tokens.as_slice() {
                ["GET", key] => match store.get(key) {
                    Some(v) => format!("OK {v}\n"),
                    None => "NOT_FOUND\n".to_string(),
                },

                ["SET", key, value] => match store.set(key.to_string(), value.to_string()) {
                    Ok(()) => "OK\n".to_string(),
                    Err(_) => "ERROR Failed to set value\n".to_string(),
                },

                ["DELETE", key] => match store.delete(key.to_string()) {
                    Ok(()) => "OK\n".to_string(),
                    Err(KVStoreError::KeyNotFound) => "ERROR Key not found in store\n".to_string(),
                },

                ["GET"] => "ERROR Missing key\n".to_string(),

                ["GET", ..] => "ERROR GET expects one argument\n".to_string(),

                ["SET"] => "ERROR Expected key and value\n".to_string(),

                ["SET", ..] => "ERROR SET expects two arguments\n".to_string(),

                [command, ..] => format!("ERROR Unknown command: {command}\n"),

                [] => "ERROR Empty request\n".to_string(),
            }
        };

        reader.get_mut().write_all(response.as_bytes())?;
    }

    Ok(())
}

pub fn start_server(listener: TcpListener, store: Arc<Mutex<KVStore>>) -> std::io::Result<()> {
    for stream in listener.incoming() {
        let stream = stream?;
        let store = Arc::clone(&store);
        thread::spawn(move || {
            if let Err(e) = handle_client(stream, store) {
                eprintln!("Client error: {e}");
            }
        });
    }

    Ok(())
}
