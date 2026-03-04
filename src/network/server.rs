//! # TCP Relay Server
//!
//! The server acts as a central relay for CRDT operations. It does not
//! perform any CRDT logic itself — it simply:
//!
//! 1. Accepts client connections.
//! 2. Assigns each client a unique replica ID.
//! 3. Sends the current state to new clients (so they can catch up).
//! 4. Broadcasts operations from one client to all other clients.
//!
//! This is a simple architecture suitable for a tutorial. In a production
//! system, you might use peer-to-peer communication instead.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::crdt::gcounter::GCounter;
use crate::crdt::rga::RgaOp;
use crate::network::protocol::{self, Message};

/// Shared state protected by a mutex.
struct ServerState {
    /// Counter for assigning unique client IDs.
    next_client_id: u32,
    /// The authoritative G-Counter state.
    counter: GCounter,
    /// All RGA operations received so far (the operation log).
    rga_ops: Vec<RgaOp>,
    /// Connected clients: replica_id -> sender channel.
    clients: HashMap<String, tokio::sync::mpsc::UnboundedSender<String>>,
}

/// Start the CRDT relay server on the given port.
///
/// The server runs until the process is terminated.
pub async fn run(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await?;
    println!("CRDT server listening on 127.0.0.1:{}", port);

    let state = Arc::new(Mutex::new(ServerState {
        next_client_id: 1,
        counter: GCounter::new(),
        rga_ops: Vec::new(),
        clients: HashMap::new(),
    }));

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("New connection from {}", addr);

        let state = Arc::clone(&state);
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, state).await {
                eprintln!("Client error: {}", e);
            }
        });
    }
}

/// Handle a single client connection.
async fn handle_client(
    socket: tokio::net::TcpStream,
    state: Arc<Mutex<ServerState>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (reader, mut writer) = socket.into_split();
    let mut reader = BufReader::new(reader);

    // Assign a replica ID
    let replica_id = {
        let mut s = state.lock().await;
        let id = format!("client_{}", s.next_client_id);
        s.next_client_id += 1;
        id
    };

    println!("Assigned replica ID: {}", replica_id);

    // Send Welcome message
    let welcome = protocol::encode(&Message::Welcome {
        replica_id: replica_id.clone(),
    });
    writer.write_all(welcome.as_bytes()).await?;

    // Send current state for synchronization
    let sync_msg = {
        let s = state.lock().await;
        protocol::encode(&Message::SyncState {
            counter: s.counter.clone(),
            rga_ops: s.rga_ops.clone(),
        })
    };
    writer.write_all(sync_msg.as_bytes()).await?;

    // Create a channel for outgoing messages to this client
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    {
        let mut s = state.lock().await;
        s.clients.insert(replica_id.clone(), tx);
    }

    // Spawn a task to forward messages from the channel to the TCP socket
    let write_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if writer.write_all(msg.as_bytes()).await.is_err() {
                break;
            }
        }
    });

    // Read messages from the client
    let mut line = String::new();
    loop {
        line.clear();
        let bytes_read = reader.read_line(&mut line).await?;
        if bytes_read == 0 {
            break; // Client disconnected
        }

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        match protocol::decode(trimmed) {
            Ok(msg) => {
                let encoded = protocol::encode(&msg);

                let mut s = state.lock().await;

                // Update server state
                match &msg {
                    Message::CounterIncrement { replica_id } => {
                        s.counter.increment(replica_id);
                    }
                    Message::TextOp(op) => {
                        s.rga_ops.push(op.clone());
                    }
                    _ => {}
                }

                // Broadcast to all other clients
                let dead_clients: Vec<String> = s
                    .clients
                    .iter()
                    .filter(|(id, _)| **id != replica_id)
                    .filter_map(|(id, tx)| {
                        if tx.send(encoded.clone()).is_err() {
                            Some(id.clone())
                        } else {
                            None
                        }
                    })
                    .collect();

                // Remove disconnected clients
                for id in dead_clients {
                    s.clients.remove(&id);
                }
            }
            Err(e) => {
                eprintln!("Failed to decode message from {}: {}", replica_id, e);
            }
        }
    }

    // Clean up
    println!("Client {} disconnected", replica_id);
    {
        let mut s = state.lock().await;
        s.clients.remove(&replica_id);
    }
    write_task.abort();

    Ok(())
}

/// Start a server for testing, returns the assigned port.
///
/// Binds to port 0 to let the OS assign a free port.
pub async fn start_test_server() -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let state = Arc::new(Mutex::new(ServerState {
        next_client_id: 1,
        counter: GCounter::new(),
        rga_ops: Vec::new(),
        clients: HashMap::new(),
    }));

    let handle = tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((socket, _addr)) => {
                    let state = Arc::clone(&state);
                    tokio::spawn(async move {
                        let _ = handle_client(socket, state).await;
                    });
                }
                Err(_) => break,
            }
        }
    });

    (port, handle)
}
