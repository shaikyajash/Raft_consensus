use serde::{Deserialize, Serialize};

// Node State
#[derive(Debug, PartialEq, Clone, Serialize)]
pub enum NodeState {
    Follower,
    Candidate,
    Leader,
}

// Log Entry
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub key: u64,
    pub value: String,
}

// Peer Information
#[derive(Debug, Clone)]
pub struct Peer {
    pub id: u64,
    pub address: String,
}

// Request Vote RPC
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteRequest {
    pub term: u64,
    pub candidate_id: u64,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteResponse {
    pub term: u64,
    pub vote_granted: bool,
}

// Append Entries RPC
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesRequest {
    pub term: u64,
    pub leader_id: u64,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesResponse {
    pub term: u64,
    pub success: bool,
    pub conflict_index: Option<u64>,
    pub conflict_term: Option<u64>,
}

// Client API
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientRequest {
    pub key: u64,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientResponse {
    pub success: bool,
    pub value: Option<String>,
}

// Node Status
#[derive(Debug, Clone, Serialize)]
pub struct NodeStatus {
    pub id: u64,
    pub state: NodeState,
    pub term: u64,
}
