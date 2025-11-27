use crate::types::LogEntry;
use tokio::time;
use std::time::Duration;

// Group 1: Persistent state - would be saved to disk in production
#[derive(Debug)]
pub struct PersistentState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
    pub log: Vec<LogEntry>,
}

impl PersistentState {
    pub fn new() -> Self {
        Self {
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
        }
    }
}

// Group 2: Volatile state - used by all nodes
#[derive(Debug)]
pub struct VolatileState {
    pub commit_index: u64,
    pub last_applied: u64,
}

impl VolatileState {
    pub fn new() -> Self {
        Self {
            commit_index: 0,
            last_applied: 0,
        }
    }
}

// Group 3: Leader-only state
#[derive(Debug)]
pub struct LeaderState {
    pub next_index: Vec<u64>,
    pub match_index: Vec<u64>,
}

impl LeaderState {
    pub fn new(peer_count: usize) -> Self {
        Self {
            next_index: vec![1; peer_count],
            match_index: vec![0; peer_count],
        }
    }
}

// Group 4: Election timer state
#[derive(Debug)]
pub struct ElectionTimerState {
    pub timer: Option<time::Instant>,
    pub timeout: Duration,
}

impl ElectionTimerState {
    pub fn new(timeout_ms: u64) -> Self {
        Self {
            timer: Some(time::Instant::now()),
            timeout: Duration::from_millis(timeout_ms),
        }
    }
}
