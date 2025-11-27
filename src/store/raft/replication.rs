use crate::types::{NodeState, LogEntry, AppendEntriesRequest, AppendEntriesResponse};
use super::node::RaftNode;
use std::sync::Arc;
use tokio::time::{self, Duration};

impl RaftNode {
    pub async fn leader_heartbeat(self: Arc<Self>) {
        log::info!("💓 Starting leader heartbeat");
        
        let heartbeat_interval = Duration::from_millis(50);
        
        while *self.state.lock().await == NodeState::Leader {
            self.send_heartbeats_to_peers().await;
            time::sleep(heartbeat_interval).await;
        }
        
        log::info!("💔 Stopping leader heartbeat");
    }

    pub async fn send_heartbeats_to_peers(&self) {
        let persistent = self.persistent.lock().await;
        let term = persistent.current_term;
        drop(persistent);
        let leader_commit = self.volatile.lock().await.commit_index;
        
        log::info!("💓 Node {} sending heartbeats/entries to {} peers", self.id, self.peers.len());
        
        let mut append_tasks = Vec::new();
        
        for (i, peer) in self.peers.iter().enumerate() {
            let leader_state = self.leader_state.lock().await;
            let peer_next_index = leader_state.next_index[i];
            drop(leader_state);
            
            let persistent = self.persistent.lock().await;
            
            let log = &persistent.log;
            let prev_log_index = peer_next_index.saturating_sub(1);
            let prev_log_term = if prev_log_index > 0 && prev_log_index <= log.len() as u64 {
                log.get((prev_log_index - 1) as usize).map(|e| e.term).unwrap_or(0)
            } else {
                0
            };
            
            // Get entries to send
            let entries: Vec<LogEntry> = if peer_next_index <= log.len() as u64 {
                log[peer_next_index as usize - 1..].to_vec()
            } else {
                Vec::new()
            };
            
            drop(persistent);
            
            if !entries.is_empty() {
                log::info!("📤 Node {} sending {} entries to peer {} (next_index: {})", 
                    self.id, entries.len(), peer.id, peer_next_index);
            }
            
            let request = AppendEntriesRequest {
                term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries: entries.clone(),
                leader_commit,
            };
            
            let peer_id = peer.id;
            let peer_address = peer.address.clone();
            let peer_index = i;
            let node = Arc::new(self.clone());
            
            let task = async move {
                match node.send_append_entries(peer_address, request).await {
                    Ok(response) => {
                        if response.success {
                            if !entries.is_empty() {
                                let mut leader_state = node.leader_state.lock().await;
                                
                                leader_state.next_index[peer_index] = peer_next_index + entries.len() as u64;
                                leader_state.match_index[peer_index] = peer_next_index + entries.len() as u64 - 1;
                                
                                log::info!("✅ Node {} replicated {} entries to peer {}", node.id, entries.len(), peer_id);
                                
                                drop(leader_state);
                                
                                // Update commit index
                                node.update_commit_index().await;
                            }
                        } else {
                            // Use conflict information for faster convergence
                            let mut leader_state = node.leader_state.lock().await;
                            
                            if let Some(conflict_idx) = response.conflict_index {
                                // Jump directly to the conflict point
                                leader_state.next_index[peer_index] = conflict_idx;
                                log::warn!("⚡ Node {} jumping next_index for peer {} to conflict point: {}", 
                                    node.id, peer_id, conflict_idx);
                            } else {
                                // Fallback: decrement by 1
                                if leader_state.next_index[peer_index] > 1 {
                                    leader_state.next_index[peer_index] -= 1;
                                    log::warn!("⬅️ Node {} decremented next_index for peer {} to {}", 
                                        node.id, peer_id, leader_state.next_index[peer_index]);
                                }
                            }
                        }
                    }
                    Err(_) => {
                        // Connection failed, will retry on next heartbeat
                    }
                }
            };
            
            append_tasks.push(task);
        }
        
        futures::future::join_all(append_tasks).await;
    }

    async fn send_append_entries(&self, address: String, request: AppendEntriesRequest) -> Result<AppendEntriesResponse, reqwest::Error> {
        let url = format!("{}/raft/append_entries", address);
        
        let response = self.http_client.post(&url)
            .json(&request)
            .send()
            .await?;
            
        response.json().await
    }

    pub async fn handle_append_entries(&self, request: AppendEntriesRequest) -> AppendEntriesResponse {
        if request.entries.is_empty() {
            log::info!("💓 Node {} received heartbeat from leader {} (term: {})", 
                self.id, request.leader_id, request.term);
        } else {
            log::info!("📨 Node {} received AppendEntries from leader {} (term: {}, entries: {})", 
                self.id, request.leader_id, request.term, request.entries.len());
        }
        
        self.reset_election_timer().await;

        let mut persistent = self.persistent.lock().await;
        
        if request.term < persistent.current_term {
            log::warn!("❌ Node {} rejecting AppendEntries - term too old ({} < {})", 
                self.id, request.term, persistent.current_term);
            let term = persistent.current_term;
            drop(persistent);
            return AppendEntriesResponse {
                term,
                success: false,
                conflict_index: None,
                conflict_term: None,
            };
        }

        if request.term >= persistent.current_term {
            persistent.current_term = request.term;
            persistent.voted_for = None;
            drop(persistent);
            *self.state.lock().await = NodeState::Follower;
            *self.current_leader.lock().await = Some(request.leader_id);
            log::debug!("📍 Node {} updated leader to {}", self.id, request.leader_id);
        } else {
            drop(persistent);
        }

        // Check if log contains entry at prev_log_index with prev_log_term
        let mut persistent = self.persistent.lock().await;
        
        if request.prev_log_index > 0 {
            if request.prev_log_index > persistent.log.len() as u64 {
                log::warn!("❌ Node {} log too short: prev_index {} > log_len {}", 
                    self.id, request.prev_log_index, persistent.log.len());
                let term = persistent.current_term;
                let conflict_index = persistent.log.len() as u64 + 1;
                drop(persistent);
                return AppendEntriesResponse {
                    term,
                    success: false,
                    conflict_index: Some(conflict_index), // "I only have up to here"
                    conflict_term: None,
                };
            }
            
            let prev_entry = &persistent.log[(request.prev_log_index - 1) as usize];
            if prev_entry.term != request.prev_log_term {
                log::warn!("❌ Node {} term mismatch at index {}: {} != {}", 
                    self.id, request.prev_log_index, prev_entry.term, request.prev_log_term);
                
                let conflict_term = prev_entry.term;
                // Find first index of the conflicting term
                let conflict_index = persistent.log
                    .iter()
                    .find(|e| e.term == conflict_term)
                    .map(|e| e.index)
                    .unwrap_or(1);
                
                let term = persistent.current_term;
                drop(persistent);
                return AppendEntriesResponse {
                    term,
                    success: false,
                    conflict_index: Some(conflict_index),
                    conflict_term: Some(conflict_term),
                };
            }
        }

        // Append new entries
        if !request.entries.is_empty() {
            // Remove conflicting entries
            persistent.log.truncate(request.prev_log_index as usize);
            
            // Append new entries
            persistent.log.extend(request.entries.clone());
            
            log::info!("📝 Node {} appended {} entries, log size now: {}", 
                self.id, request.entries.len(), persistent.log.len());
        }
        
        let term = persistent.current_term;
        let log_len = persistent.log.len() as u64;
        drop(persistent);

        // Update commit index
        let mut volatile = self.volatile.lock().await;
        if request.leader_commit > volatile.commit_index {
            let new_commit_index = std::cmp::min(request.leader_commit, log_len);
            volatile.commit_index = new_commit_index;
            log::info!("📌 Node {} updated commit_index to {}", self.id, new_commit_index);
        }
        drop(volatile);

        AppendEntriesResponse {
            term,
            success: true,
            conflict_index: None,
            conflict_term: None,
        }
    }
}
