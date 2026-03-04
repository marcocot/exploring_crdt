//! # CRDT Tutorial — CLI Entry Point
//!
//! Run a collaborative editing session using CRDTs.
//!
//! ## Usage
//!
//! Start the server:
//! ```bash
//! crdt_tutorial server --port 4000
//! ```
//!
//! Connect clients (in separate terminals):
//! ```bash
//! crdt_tutorial client --addr 127.0.0.1:4000
//! ```

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "crdt_tutorial",
    about = "A didactic CRDT application — collaborative text editing with CRDTs"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the relay server
    Server {
        /// Port to listen on
        #[arg(short, long, default_value_t = 4000)]
        port: u16,
    },
    /// Connect as a client
    Client {
        /// Server address (host:port)
        #[arg(short, long, default_value = "127.0.0.1:4000")]
        addr: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Server { port } => {
            crdt_tutorial::network::server::run(port).await?;
        }
        Commands::Client { addr } => {
            crdt_tutorial::network::client::run(&addr).await?;
        }
    }

    Ok(())
}
