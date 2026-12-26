use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use distributed_kv_store::kvstore::KVStore;
use distributed_kv_store::server::start_server;

fn start_test_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    thread::spawn(move || {
        let store = Arc::new(Mutex::new(KVStore::from([])));
        start_server(listener, store).unwrap();
    });
    addr
}

// Reads time out, so a blocked server fails the test instead of hanging it.
fn connect(addr: &str) -> BufReader<TcpStream> {
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    BufReader::new(stream)
}

fn send_command(reader: &mut BufReader<TcpStream>, command: &str) -> String {
    writeln!(reader.get_mut(), "{command}").unwrap();

    let mut response = String::new();
    reader.read_line(&mut response).unwrap();
    response
}

#[test]
fn test_set_and_get() {
    let addr = start_test_server();
    let stream = TcpStream::connect(addr).unwrap();
    let mut reader = BufReader::new(stream);

    assert_eq!(send_command(&mut reader, "SET name Andrew"), "OK\n");
    assert_eq!(send_command(&mut reader, "GET name"), "OK Andrew\n");
}

#[test]
fn test_get_missing_key() {
    let addr = start_test_server();
    let stream = TcpStream::connect(addr).unwrap();
    let mut reader = BufReader::new(stream);

    assert_eq!(send_command(&mut reader, "GET missing"), "NOT_FOUND\n");
}

#[test]
fn test_overwrite_key() {
    let addr = start_test_server();
    let stream = TcpStream::connect(addr).unwrap();
    let mut reader = BufReader::new(stream);

    assert_eq!(send_command(&mut reader, "SET name Andrew"), "OK\n");
    assert_eq!(send_command(&mut reader, "SET name Bob"), "OK\n");
    assert_eq!(send_command(&mut reader, "GET name"), "OK Bob\n");
}

#[test]
fn test_unknown_command() {
    let addr = start_test_server();
    let stream = TcpStream::connect(addr).unwrap();
    let mut reader = BufReader::new(stream);

    assert_eq!(
        send_command(&mut reader, "INVALID"),
        "ERROR Unknown command: INVALID\n"
    );
}

#[test]
fn test_delete_existing_key() {
    let addr = start_test_server();
    let stream = TcpStream::connect(addr).unwrap();
    let mut reader = BufReader::new(stream);

    assert_eq!(send_command(&mut reader, "SET name Andrew"), "OK\n");
    assert_eq!(send_command(&mut reader, "SET color blue"), "OK\n");
    assert_eq!(send_command(&mut reader, "DELETE name"), "OK\n");

    assert_eq!(send_command(&mut reader, "GET name"), "NOT_FOUND\n");
    // Other keys are untouched.
    assert_eq!(send_command(&mut reader, "GET color"), "OK blue\n");
}

#[test]
fn test_delete_missing_key() {
    let addr = start_test_server();
    let stream = TcpStream::connect(addr).unwrap();
    let mut reader = BufReader::new(stream);

    assert_eq!(
        send_command(&mut reader, "DELETE missing"),
        "ERROR Key not found in store\n"
    );
    // The connection is still usable after the error.
    assert_eq!(send_command(&mut reader, "SET name Andrew"), "OK\n");
}

#[test]
fn test_delete_key_twice() {
    let addr = start_test_server();
    let stream = TcpStream::connect(addr).unwrap();
    let mut reader = BufReader::new(stream);

    assert_eq!(send_command(&mut reader, "SET name Andrew"), "OK\n");
    assert_eq!(send_command(&mut reader, "DELETE name"), "OK\n");
    assert_eq!(
        send_command(&mut reader, "DELETE name"),
        "ERROR Key not found in store\n"
    );
}

#[test]
fn test_set_after_delete() {
    let addr = start_test_server();
    let stream = TcpStream::connect(addr).unwrap();
    let mut reader = BufReader::new(stream);

    assert_eq!(send_command(&mut reader, "SET name Andrew"), "OK\n");
    assert_eq!(send_command(&mut reader, "DELETE name"), "OK\n");
    assert_eq!(send_command(&mut reader, "SET name Bob"), "OK\n");
    assert_eq!(send_command(&mut reader, "GET name"), "OK Bob\n");
}

#[test]
fn test_delete_persists_across_connections() {
    let addr = start_test_server();

    {
        let stream = TcpStream::connect(&addr).unwrap();
        let mut reader = BufReader::new(stream);
        assert_eq!(send_command(&mut reader, "SET name Andrew"), "OK\n");
        assert_eq!(send_command(&mut reader, "DELETE name"), "OK\n");
    }

    // A new client sees the delete made by the previous one.
    let stream = TcpStream::connect(&addr).unwrap();
    let mut reader = BufReader::new(stream);
    assert_eq!(send_command(&mut reader, "GET name"), "NOT_FOUND\n");
}

#[test]
fn test_idle_client_does_not_block_others() {
    let addr = start_test_server();
    let mut idle = connect(&addr);
    let mut active = connect(&addr);

    assert_eq!(send_command(&mut active, "SET name Andrew"), "OK\n");
    assert_eq!(send_command(&mut active, "GET name"), "OK Andrew\n");

    // The idle client is still being served too.
    assert_eq!(send_command(&mut idle, "GET name"), "OK Andrew\n");
}

#[test]
fn test_clients_share_the_same_store() {
    let addr = start_test_server();
    let mut a = connect(&addr);
    let mut b = connect(&addr);

    assert_eq!(send_command(&mut a, "SET name Andrew"), "OK\n");
    assert_eq!(send_command(&mut b, "GET name"), "OK Andrew\n");

    assert_eq!(send_command(&mut b, "SET name Bob"), "OK\n");
    assert_eq!(send_command(&mut a, "GET name"), "OK Bob\n");

    assert_eq!(send_command(&mut a, "DELETE name"), "OK\n");
    assert_eq!(send_command(&mut b, "GET name"), "NOT_FOUND\n");
}

#[test]
fn test_concurrent_writes_are_all_stored() {
    const CLIENTS: usize = 10;
    const KEYS: usize = 50;

    let addr = start_test_server();

    let handles: Vec<_> = (0..CLIENTS)
        .map(|c| {
            let addr = addr.clone();
            thread::spawn(move || {
                let mut client = connect(&addr);
                for k in 0..KEYS {
                    let command = format!("SET key-{c}-{k} value-{c}-{k}");
                    assert_eq!(send_command(&mut client, &command), "OK\n");
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().unwrap();
    }

    let mut client = connect(&addr);
    for c in 0..CLIENTS {
        for k in 0..KEYS {
            assert_eq!(
                send_command(&mut client, &format!("GET key-{c}-{k}")),
                format!("OK value-{c}-{k}\n")
            );
        }
    }
}

#[test]
fn test_client_error_does_not_affect_others() {
    let addr = start_test_server();
    let mut good = connect(&addr);
    let mut bad = connect(&addr);

    assert_eq!(send_command(&mut good, "SET name Andrew"), "OK\n");

    // Invalid UTF-8 makes the server fail to read from this client and drop it.
    bad.get_mut().write_all(b"\xff\xfe\n").unwrap();
    let mut response = String::new();
    assert_eq!(bad.read_line(&mut response).unwrap(), 0);

    // Existing and new clients still work.
    assert_eq!(send_command(&mut good, "GET name"), "OK Andrew\n");
    let mut new = connect(&addr);
    assert_eq!(send_command(&mut new, "GET name"), "OK Andrew\n");
}

#[test]
fn test_server_survives_failed_accept() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    // With no client waiting, accept on a non-blocking listener returns an error.
    listener.set_nonblocking(true).unwrap();
    let control = listener.try_clone().unwrap();

    thread::spawn(move || {
        let store = Arc::new(Mutex::new(KVStore::from([])));
        start_server(listener, store).unwrap();
    });

    // Give accept time to fail, then let it work normally again.
    thread::sleep(Duration::from_millis(300));
    control.set_nonblocking(false).unwrap();
    drop(control);

    let mut client = connect(&addr);
    assert_eq!(send_command(&mut client, "SET name Andrew"), "OK\n");
}
