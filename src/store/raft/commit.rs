use crate::types::NodeState;
use super::node::RaftNode;
use std::sync::Arc;
use tokio::time::{self, Duration};

impl RaftNode {
    // Update commit index based on match_index
    pub async fn update_commit_index(&self) {
        let leader_state = self.leader_state.lock().await;
        let match_index = leader_state.match_index.clone();
        drop(leader_state);
        
        let mut indices = match_index.clone();
        indices.sort();
        
        // Get the median (majority) index
        let majority_index = indices[indices.len() / 2];
        
        let mut volatile = self.volatile.lock().await;
        
        if majority_index > volatile.commit_index {
            let persistent = self.persistent.lock().await;
            if majority_index <= persistent.log.len() as u64 {
                let entry = &persistent.log[(majority_index - 1) as usize];
                if entry.term == persistent.current_term {
                    drop(persistent);
                    volatile.commit_index = majority_index;
                    log::info!("📌 Node {} (leader) updated commit_index to {}", self.id, majority_index);
                }
            }
        }
    }

    // Apply committed entries to state machine
    pub async fn apply_committed_entries(self: Arc<Self>) {
        loop {
            let volatile = self.volatile.lock().await;
            let commit_index = volatile.commit_index;
            let last_applied = volatile.last_applied;
            drop(volatile);
            
            if commit_index > last_applied {
                let persistent = self.persistent.lock().await;
                let log = &persistent.log;
                
                for i in (last_applied + 1)..=commit_index {
                    if i > 0 && i <= log.len() as u64 {
                        let entry = &log[(i - 1) as usize];
                        self.kv_store.set(entry.key, entry.value.clone()).await;
                        log::info!("✅ Node {} applied to state machine: {} = {} (index: {})", 
                            self.id, entry.key, entry.value, i);
                    }
                }
                
                drop(persistent);
                self.volatile.lock().await.last_applied = commit_index;
            }
            
            // Check every 10ms
            time::sleep(Duration::from_millis(10)).await;
            
            // Exit if no longer in state machine application mode
            let state = self.state.lock().await.clone();
            let volatile = self.volatile.lock().await;
            if state == NodeState::Follower || state == NodeState::Candidate {
                // Followers also apply committed entries
                if volatile.commit_index <= volatile.last_applied {
                    drop(volatile);
                    time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}
