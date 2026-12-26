use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

use distributed_kv_store::kvstore::KVStore;
use distributed_kv_store::server::start_server;

fn start_test_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    thread::spawn(move || {
        let store = KVStore::from([]);
        start_server(listener, store).unwrap();
    });
    addr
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

    // The first client has disconnected, so the server can accept another.
    let stream = TcpStream::connect(&addr).unwrap();
    let mut reader = BufReader::new(stream);
    assert_eq!(send_command(&mut reader, "GET name"), "NOT_FOUND\n");
}
