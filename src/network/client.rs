//! # TCP Client
//!
//! Each client connects to the relay server and participates in the
//! collaborative editing session. The client:
//!
//! 1. Connects to the server and receives a replica ID and current state.
//! 2. Maintains local CRDT replicas (G-Counter and RGA).
//! 3. Provides an interactive REPL for the user to perform operations.
//! 4. Sends local operations to the server.
//! 5. Receives and applies remote operations from other clients.

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::crdt::gcounter::GCounter;
use crate::crdt::rga::Rga;
use crate::network::protocol::{self, Message};

/// Run the interactive client, connecting to the given server address.
#[allow(clippy::too_many_lines)]
pub async fn run(addr: &str) -> Result<(), Box<dyn std::error::Error>> {
    let socket = TcpStream::connect(addr).await?;
    println!("Connected to server at {addr}");

    let (reader, writer) = socket.into_split();
    let mut reader = BufReader::new(reader);
    let writer = std::sync::Arc::new(tokio::sync::Mutex::new(writer));

    // Read Welcome message
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let welcome = protocol::decode(line.trim())?;
    let replica_id = match welcome {
        Message::Welcome { replica_id } => {
            println!("Assigned replica ID: {replica_id}");
            replica_id
        }
        _ => return Err("Expected Welcome message".into()),
    };

    // Read SyncState message
    line.clear();
    reader.read_line(&mut line).await?;
    let sync = protocol::decode(line.trim())?;

    let counter = std::sync::Arc::new(tokio::sync::Mutex::new(GCounter::new()));
    let rga = std::sync::Arc::new(tokio::sync::Mutex::new(Rga::new(&replica_id)));

    // Apply sync state
    match sync {
        Message::SyncState {
            counter: remote_counter,
            rga_ops,
        } => {
            let counter_val = {
                let mut c = counter.lock().await;
                c.merge(&remote_counter);
                c.value()
            };
            let text = {
                let mut r = rga.lock().await;
                for op in &rga_ops {
                    r.apply(op);
                }
                r.text()
            };
            println!("Synced state: counter={counter_val}, document=\"{text}\"");
        }
        _ => return Err("Expected SyncState message".into()),
    }

    // Spawn a task to receive remote operations
    let counter_recv = std::sync::Arc::clone(&counter);
    let rga_recv = std::sync::Arc::clone(&rga);
    let recv_task = tokio::spawn(async move {
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) => {
                    println!("\nServer disconnected.");
                    break;
                }
                Ok(_) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    match protocol::decode(trimmed) {
                        Ok(Message::CounterIncrement { replica_id }) => {
                            let mut c = counter_recv.lock().await;
                            c.increment(&replica_id);
                            let val = c.value();
                            drop(c);
                            println!(
                                "\n[remote] Counter incremented by {replica_id}. Value: {val}"
                            );
                            print!("> ");
                        }
                        Ok(Message::TextOp(op)) => {
                            let mut r = rga_recv.lock().await;
                            r.apply(&op);
                            let text = r.text();
                            drop(r);
                            println!("\n[remote] Text updated: \"{text}\"");
                            print!("> ");
                        }
                        Ok(_) => {}
                        Err(e) => {
                            eprintln!("\nFailed to decode message: {e}");
                        }
                    }
                }
                Err(e) => {
                    eprintln!("\nRead error: {e}");
                    break;
                }
            }
        }
    });

    // Interactive REPL
    println!();
    println!("Commands:");
    println!("  insert <pos> <char>  - Insert a character at position");
    println!("  delete <pos>         - Delete character at position");
    println!("  incr                 - Increment the counter");
    println!("  text                 - Show the current document");
    println!("  counter              - Show the counter value");
    println!("  help                 - Show this help");
    println!("  quit                 - Disconnect and exit");
    println!();

    let stdin = tokio::io::BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();

    loop {
        eprint!("> ");
        let Some(input) = lines.next_line().await? else {
            break;
        };

        let parts: Vec<&str> = input.split_whitespace().collect();
        if parts.is_empty() {
            continue;
        }

        match parts[0] {
            "insert" => {
                if parts.len() != 3 {
                    println!("Usage: insert <pos> <char>");
                    continue;
                }
                let pos: usize = if let Ok(p) = parts[1].parse() { p } else {
                    println!("Invalid position");
                    continue;
                };
                let ch: char = if let Some(c) = parts[2].chars().next() { c } else {
                    println!("Invalid character");
                    continue;
                };

                let mut r = rga.lock().await;
                if pos > r.len() {
                    println!("Position {} out of range (document length: {})", pos, r.len());
                    continue;
                }
                let op = r.insert(pos, ch);
                println!("Inserted '{}' at position {}. Text: \"{}\"", ch, pos, r.text());
                drop(r);

                let msg = protocol::encode(&Message::TextOp(op));
                writer.lock().await.write_all(msg.as_bytes()).await?;
            }

            "delete" => {
                if parts.len() != 2 {
                    println!("Usage: delete <pos>");
                    continue;
                }
                let pos: usize = if let Ok(p) = parts[1].parse() { p } else {
                    println!("Invalid position");
                    continue;
                };

                let mut r = rga.lock().await;
                if pos >= r.len() {
                    println!("Position {} out of range (document length: {})", pos, r.len());
                    continue;
                }
                let op = r.delete(pos);
                println!("Deleted character at position {}. Text: \"{}\"", pos, r.text());
                drop(r);

                let msg = protocol::encode(&Message::TextOp(op));
                writer.lock().await.write_all(msg.as_bytes()).await?;
            }

            "incr" => {
                let mut c = counter.lock().await;
                c.increment(&replica_id);
                println!("Counter incremented. Value: {}", c.value());
                drop(c);

                let msg = protocol::encode(&Message::CounterIncrement {
                    replica_id: replica_id.clone(),
                });
                writer.lock().await.write_all(msg.as_bytes()).await?;
            }

            "text" => {
                let r = rga.lock().await;
                let (text, len) = (r.text(), r.len());
                drop(r);
                println!("Document: \"{text}\" (length: {len})");
            }

            "counter" => {
                let c = counter.lock().await;
                let val = c.value();
                drop(c);
                println!("Counter value: {val}");
            }

            "help" => {
                println!("Commands:");
                println!("  insert <pos> <char>  - Insert a character at position");
                println!("  delete <pos>         - Delete character at position");
                println!("  incr                 - Increment the counter");
                println!("  text                 - Show the current document");
                println!("  counter              - Show the counter value");
                println!("  help                 - Show this help");
                println!("  quit                 - Disconnect and exit");
            }

            "quit" | "exit" => {
                println!("Disconnecting...");
                break;
            }

            _ => {
                println!("Unknown command: '{}'. Type 'help' for available commands.", parts[0]);
            }
        }
    }

    recv_task.abort();
    Ok(())
}
