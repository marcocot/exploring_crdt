//! Integration tests for the CRDT tutorial.
//!
//! These tests verify that two clients can connect to a server,
//! exchange CRDT operations, and converge to the same state.

use crdt_tutorial::crdt::gcounter::GCounter;
use crdt_tutorial::crdt::rga::Rga;
use crdt_tutorial::network::protocol::{self, Message};
use crdt_tutorial::network::server;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

/// Helper: connect to the server and receive Welcome + SyncState.
/// Returns (replica_id, reader, writer).
async fn connect_client(
    port: u16,
) -> (
    String,
    tokio::io::BufReader<tokio::net::tcp::OwnedReadHalf>,
    tokio::net::tcp::OwnedWriteHalf,
) {
    let socket = TcpStream::connect(format!("127.0.0.1:{}", port))
        .await
        .expect("failed to connect");
    let (reader, writer) = socket.into_split();
    let mut reader = BufReader::new(reader);

    // Read Welcome
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let replica_id = match protocol::decode(line.trim()).unwrap() {
        Message::Welcome { replica_id } => replica_id,
        other => panic!("Expected Welcome, got: {:?}", other),
    };

    // Read SyncState
    line.clear();
    reader.read_line(&mut line).await.unwrap();
    match protocol::decode(line.trim()).unwrap() {
        Message::SyncState { .. } => {}
        other => panic!("Expected SyncState, got: {:?}", other),
    }

    (replica_id, reader, writer)
}

/// Helper: read a single message from a client reader.
async fn read_message(
    reader: &mut tokio::io::BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> Message {
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    protocol::decode(line.trim()).unwrap()
}

#[tokio::test]
async fn test_two_clients_counter_convergence() {
    // Start server
    let (port, server_handle) = server::start_test_server().await;

    // Give server a moment to start
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Connect two clients
    let (id_a, mut reader_a, mut writer_a) = connect_client(port).await;
    let (id_b, mut reader_b, mut writer_b) = connect_client(port).await;

    // Client A increments counter
    let msg = protocol::encode(&Message::CounterIncrement {
        replica_id: id_a.clone(),
    });
    writer_a.write_all(msg.as_bytes()).await.unwrap();

    // Client B should receive the increment
    let received = read_message(&mut reader_b).await;
    match received {
        Message::CounterIncrement { replica_id } => {
            assert_eq!(replica_id, id_a);
        }
        other => panic!("Expected CounterIncrement, got: {:?}", other),
    }

    // Client B increments counter
    let msg = protocol::encode(&Message::CounterIncrement {
        replica_id: id_b.clone(),
    });
    writer_b.write_all(msg.as_bytes()).await.unwrap();

    // Client A should receive the increment
    let received = read_message(&mut reader_a).await;
    match received {
        Message::CounterIncrement { replica_id } => {
            assert_eq!(replica_id, id_b);
        }
        other => panic!("Expected CounterIncrement, got: {:?}", other),
    }

    // Both clients build their counters from operations
    let mut counter_a = GCounter::new();
    counter_a.increment(&id_a);
    counter_a.increment(&id_b);

    let mut counter_b = GCounter::new();
    counter_b.increment(&id_a);
    counter_b.increment(&id_b);

    assert_eq!(counter_a.value(), 2);
    assert_eq!(counter_b.value(), 2);
    assert_eq!(counter_a.value(), counter_b.value());

    server_handle.abort();
}

#[tokio::test]
async fn test_two_clients_text_convergence() {
    // Start server
    let (port, server_handle) = server::start_test_server().await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Connect two clients
    let (id_a, mut reader_a, mut writer_a) = connect_client(port).await;
    let (id_b, mut reader_b, mut writer_b) = connect_client(port).await;

    // Create local RGA replicas
    let mut rga_a = Rga::new(&id_a);
    let mut rga_b = Rga::new(&id_b);

    // Client A inserts "Hi"
    let op1 = rga_a.insert(0, 'H');
    let msg = protocol::encode(&Message::TextOp(op1.clone()));
    writer_a.write_all(msg.as_bytes()).await.unwrap();

    let op2 = rga_a.insert(1, 'i');
    let msg = protocol::encode(&Message::TextOp(op2.clone()));
    writer_a.write_all(msg.as_bytes()).await.unwrap();

    // Client B receives both operations
    let received = read_message(&mut reader_b).await;
    if let Message::TextOp(op) = received {
        rga_b.apply(&op);
    }
    let received = read_message(&mut reader_b).await;
    if let Message::TextOp(op) = received {
        rga_b.apply(&op);
    }

    // Both should have "Hi"
    assert_eq!(rga_a.text(), "Hi");
    assert_eq!(rga_b.text(), "Hi");

    // Client B appends "!"
    let op3 = rga_b.insert(2, '!');
    let msg = protocol::encode(&Message::TextOp(op3.clone()));
    writer_b.write_all(msg.as_bytes()).await.unwrap();

    // Client A receives the operation
    let received = read_message(&mut reader_a).await;
    if let Message::TextOp(op) = received {
        rga_a.apply(&op);
    }

    // Both should have "Hi!"
    assert_eq!(rga_a.text(), "Hi!");
    assert_eq!(rga_b.text(), "Hi!");

    server_handle.abort();
}

#[tokio::test]
async fn test_new_client_receives_sync_state() {
    // Start server
    let (port, server_handle) = server::start_test_server().await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Client A connects and sends some operations
    let (id_a, _reader_a, mut writer_a) = connect_client(port).await;

    let mut rga_a = Rga::new(&id_a);
    let op = rga_a.insert(0, 'X');
    let msg = protocol::encode(&Message::TextOp(op));
    writer_a.write_all(msg.as_bytes()).await.unwrap();

    let msg = protocol::encode(&Message::CounterIncrement {
        replica_id: id_a.clone(),
    });
    writer_a.write_all(msg.as_bytes()).await.unwrap();

    // Give server time to process
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Client B connects — should receive sync state
    let socket = TcpStream::connect(format!("127.0.0.1:{}", port))
        .await
        .unwrap();
    let (reader, _writer) = socket.into_split();
    let mut reader = BufReader::new(reader);

    // Welcome
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let id_b = match protocol::decode(line.trim()).unwrap() {
        Message::Welcome { replica_id } => replica_id,
        other => panic!("Expected Welcome, got: {:?}", other),
    };

    // SyncState should include the counter and text op
    line.clear();
    reader.read_line(&mut line).await.unwrap();
    match protocol::decode(line.trim()).unwrap() {
        Message::SyncState { counter, rga_ops } => {
            assert_eq!(counter.value(), 1, "Counter should be 1 after one increment");
            assert!(!rga_ops.is_empty(), "Should have at least one RGA op");

            // Apply sync state to a new RGA
            let mut rga_b = Rga::new(&id_b);
            for op in &rga_ops {
                rga_b.apply(op);
            }
            assert_eq!(rga_b.text(), "X");
        }
        other => panic!("Expected SyncState, got: {:?}", other),
    }

    server_handle.abort();
}
