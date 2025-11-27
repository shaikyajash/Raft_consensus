use crate::types::{NodeState, LogEntry};
use super::node::RaftNode;

impl RaftNode {
    // Client command - add entry to log
    pub async fn client_request(&self, key: u64, value: String) -> Result<(), String> {
        let state = self.state.lock().await.clone();
        if state != NodeState::Leader {
            return Err("Not the leader".to_string());
        }
        drop(state);

        let mut persistent = self.persistent.lock().await;
        let term = persistent.current_term;
        
        let index = persistent.log.len() as u64 + 1;
        let entry = LogEntry {
            term,
            index,
            key,
            value,
        };
        
        persistent.log.push(entry.clone());
        log::info!("📝 Node {} (leader) added entry to log at index {}", self.id, index);
        drop(persistent);

        // Trigger immediate replication
        self.send_heartbeats_to_peers().await;

        Ok(())
    }
}
