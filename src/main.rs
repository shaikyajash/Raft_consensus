mod store;
mod handlers;
mod types;

use axum::{
    routing::{get, post},
    Router,
};
use store::RaftNode;
use types::Peer;
use std::sync::Arc;
use tokio::time;
use std::time::Duration;

#[tokio::main]
async fn main() {
    // Initialize logger with INFO level by default
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    // Read node configuration from environment variables
    let node_id: u64 = std::env::var("NODE_ID")
        .unwrap_or_else(|_| "1".to_string())
        .parse()
        .expect("NODE_ID must be a number");
    
    let port: u16 = std::env::var("PORT")
        .unwrap_or_else(|_| "8080".to_string())
        .parse()
        .expect("PORT must be a number");

    println!("🚀 Starting Raft Key-Value Store - Node {}", node_id);
    println!("📡 Server: http://localhost:{}", port);

    println!("👥 CLIENT ENDPOINTS:");
    println!("   GET  /client/get/:key  - Read value");
    println!("   POST /client/set       - Write value");
    println!("   GET  /status           - Node status");

    println!("");
    println!("🔗 RAFT ENDPOINTS (node-to-node):");
    println!("   POST /raft/append_entries");
    println!("   POST /raft/request_vote");
    println!("");

    println!("🔄 BACKGROUND PROCESSES:");
    println!("   • Election timeout checker");
    println!("   • State monitor");
    println!("   • Automatic leader election");

    // Create peers (other nodes in the cluster)
    let peers = vec![
        Peer { id: 1, address: "http://192.168.137.68:7001".to_string() },
        Peer { id: 2, address: "http://192.168.137.131:7002".to_string() },
        // Peer { id: 3, address: "http://192.168.138.79:7003".to_string() }, //->This server
        Peer { id: 4, address: "http://192.168.138.252:7004".to_string() },
        Peer { id: 5, address: "http://192.168.137.144:7005".to_string() },
        Peer { id: 6, address: "http://192.168.137.145:7006".to_string() },
    ];

    // Filter out our own node from peers
    let filtered_peers: Vec<Peer> = peers
        .into_iter()
        .filter(|peer| peer.id != node_id)
        .collect();

    // Create Raft node
    let node = Arc::new(RaftNode::new(node_id, filtered_peers));

    // Start background tasks
    start_background_tasks(node.clone());

    // Build routes
    let app = Router::new()
        // Client Endpoints
        .route("/client/get/:key", get(handlers::get_key))
        .route("/client/set", post(handlers::set_key))
        .route("/status", get(handlers::status))
        // Raft consensus API Endpoints
        .route("/raft/append_entries", post(handlers::append_entries))
        .route("/raft/request_vote", post(handlers::request_vote))
        .with_state(node);

    // Starting Server
    let addr = format!("0.0.0.0:{}", port);

    let listener = match tokio::net::TcpListener::bind(&addr).await {
        Ok(l) => {
            println!("🚀 Server listening on {}", addr);
            l
        }
        Err(e) => {
            eprintln!("❌ Failed to bind to {}: {}", addr, e);
            std::process::exit(1);
        }
    };

    axum::serve(listener, app).await.unwrap();
}

fn start_background_tasks(node: Arc<RaftNode>) {
    // Task 1: Election timeout checker (runs every 100ms)
    let election_node = node.clone();
    tokio::spawn(async move {
        loop {
            election_node.check_election_timeout().await;
            time::sleep(Duration::from_millis(100)).await;
        }
    });

    // Task 2: Apply committed entries (for all nodes)
    let apply_node = node.clone();
    tokio::spawn(async move {
        apply_node.apply_committed_entries().await;
    });

    // Task 3: State monitor (logs state changes)
    let monitor_node = node.clone();
    tokio::spawn(async move {
        let mut last_state = types::NodeState::Follower;
        loop {
            let current_state = monitor_node.state.lock().await.clone();
            if current_state != last_state {
                log::info!("🔄 Node state changed: {:?} → {:?}", last_state, current_state);
                last_state = current_state;
            }
            time::sleep(Duration::from_secs(2)).await;
        }
    });
}