use crate::types::{NodeState, Peer};
use super::state::{PersistentState, VolatileState, LeaderState, ElectionTimerState};
use crate::store::kv_store::KVStore;
use tokio::{sync::Mutex, time};
use std::sync::Arc;
use std::time::Duration;
use rand::Rng;
use reqwest::Client;

pub struct RaftNode {
    pub id: u64,
    pub state: Arc<Mutex<NodeState>>,              // Lock 1: Current role
    pub persistent: Arc<Mutex<PersistentState>>,   // Lock 2: Term, voted_for, log
    pub volatile: Arc<Mutex<VolatileState>>,       // Lock 3: Commit & apply indices
    pub leader_state: Arc<Mutex<LeaderState>>,     // Lock 4: Leader tracking
    pub election: Arc<Mutex<ElectionTimerState>>,  // Lock 5: Election timer
    pub current_leader: Arc<Mutex<Option<u64>>>,   // Lock 6: Current leader ID (for forwarding)
    pub kv_store: KVStore,
    pub election_timeout_range: (u64, u64),
    pub peers: Vec<Peer>,
    pub http_client: Client,
}

impl RaftNode {
    pub fn new(id: u64, peers: Vec<Peer>) -> Self {
        // Generate initial timeout before creating the node (not in async context)
        let timeout_ms = rand::thread_rng().gen_range(150..300);
        let peer_count = peers.len();
        
        Self {
            id,
            state: Arc::new(Mutex::new(NodeState::Follower)),
            persistent: Arc::new(Mutex::new(PersistentState::new())),
            volatile: Arc::new(Mutex::new(VolatileState::new())),
            leader_state: Arc::new(Mutex::new(LeaderState::new(peer_count))),
            election: Arc::new(Mutex::new(ElectionTimerState::new(timeout_ms))),
            current_leader: Arc::new(Mutex::new(None)),
            kv_store: KVStore::new(),
            election_timeout_range: (150, 300),
            peers,
            http_client: Client::new(),
        }
    }

    pub async fn reset_election_timer(&self) {
        // Generate random timeout before the async operation
        let timeout_ms = {
            let mut rng = rand::thread_rng();
            rng.gen_range(self.election_timeout_range.0..self.election_timeout_range.1)
        };
        let timeout = Duration::from_millis(timeout_ms);
        
        let mut election = self.election.lock().await;
        election.timeout = timeout;
        election.timer = Some(time::Instant::now());
        drop(election);
        
        log::debug!("⏰ Reset election timer to {}ms", timeout_ms);
    }

    // Get leader address for forwarding
    pub async fn get_leader_address(&self) -> Option<String> {
        let leader_id = self.current_leader.lock().await;
        if let Some(id) = *leader_id {
            // Find the peer with this ID
            for peer in &self.peers {
                if peer.id == id {
                    return Some(peer.address.clone());
                }
            }
        }
        None
    }
}

impl Clone for RaftNode {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            state: Arc::clone(&self.state),
            persistent: Arc::clone(&self.persistent),
            volatile: Arc::clone(&self.volatile),
            leader_state: Arc::clone(&self.leader_state),
            election: Arc::clone(&self.election),
            current_leader: Arc::clone(&self.current_leader),
            kv_store: self.kv_store.clone(),
            election_timeout_range: self.election_timeout_range,
            peers: self.peers.clone(),
            http_client: self.http_client.clone(),
        }
    }
}
