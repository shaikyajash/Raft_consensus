use crate::types::{NodeState, RequestVoteRequest, RequestVoteResponse};
use super::node::RaftNode;
use std::sync::Arc;

impl RaftNode {
    pub async fn check_election_timeout(&self) {
        let state = self.state.lock().await.clone();
        
        // Leaders don't need to start elections
        if state == NodeState::Leader {
            return;
        }
        
        let election = self.election.lock().await;
        
        if let Some(last_time) = election.timer {
            if last_time.elapsed() > election.timeout {
                let timeout = election.timeout;
                drop(election);
                log::warn!("⏰ Election timeout after {:?} - starting election", timeout);
                self.start_election().await;
            }
        }
    }

    pub async fn start_election(&self) {
        // Check if already a leader
        let state = self.state.lock().await.clone();
        if state == NodeState::Leader {
            log::debug!("Already leader, skipping election");
            return;
        }
        
        log::info!("🚀 Node {} starting election", self.id);
        
        let mut persistent = self.persistent.lock().await;
        persistent.current_term += 1;
        persistent.voted_for = Some(self.id);
        let term = persistent.current_term;
        drop(persistent);
        
        *self.state.lock().await = NodeState::Candidate;
        
        log::info!("🎯 Node {} became candidate for term {}", self.id, term);
        
        self.reset_election_timer().await;
        self.request_votes_from_peers(term).await;
    }

    async fn request_votes_from_peers(&self, term: u64) {
        log::info!("🗳️ Node {} requesting votes from {} peers for term {}", self.id, self.peers.len(), term);
        
        // If no peers, become leader immediately (single-node cluster)
        if self.peers.is_empty() {
            log::info!("✅ Node {} won election (single node cluster)", self.id);
            self.become_leader().await;
            return;
        }
        
        let persistent = self.persistent.lock().await;
        let last_log_index = persistent.log.len() as u64;
        let last_log_term = persistent.log.last().map(|e| e.term).unwrap_or(0);
        drop(persistent);
        
        let mut vote_tasks = Vec::new();
        for peer in &self.peers {
            let request = RequestVoteRequest {
                term,
                candidate_id: self.id,
                last_log_index,
                last_log_term,
            };
            log::debug!("📤 Sending vote request to peer {} at {}", peer.id, peer.address);
            let task = self.send_request_vote(peer.address.clone(), request);
            vote_tasks.push(task);
        }
        
        let results = futures::future::join_all(vote_tasks).await;
        
        let mut granted_votes = 1; // Count our own vote
        let mut failed_votes = 0;
        
        for (i, result) in results.iter().enumerate() {
            match result {
                Ok(response) => {
                    if response.vote_granted {
                        granted_votes += 1;
                        log::info!("✅ Peer {} granted vote", self.peers[i].id);
                    } else {
                        log::info!("❌ Peer {} denied vote", self.peers[i].id);
                    }
                    
                    if response.term > term {
                        let mut persistent = self.persistent.lock().await;
                        persistent.current_term = response.term;
                        persistent.voted_for = None;
                        drop(persistent);
                        *self.state.lock().await = NodeState::Follower;
                        self.reset_election_timer().await;
                        log::info!("📢 Node {} stepping down due to higher term {}", self.id, response.term);
                        return;
                    }
                }
                Err(e) => {
                    failed_votes += 1;
                    log::warn!("❌ Vote request to peer {} failed: {}", self.peers[i].id, e);
                }
            }
        }
        
        let total_nodes = self.peers.len() + 1;
        let majority = total_nodes / 2 + 1;
        
        log::info!("🗳️ Vote tally: {} granted, {} failed, need {} for majority", granted_votes, failed_votes, majority);
        
        if granted_votes >= majority {
            log::info!("✅ Node {} won election with {}/{} votes", self.id, granted_votes, total_nodes);
            self.become_leader().await;
        } else {
            log::warn!("❌ Node {} lost election with {}/{} votes", self.id, granted_votes, total_nodes);
            *self.state.lock().await = NodeState::Follower;
            self.persistent.lock().await.voted_for = None;
            self.reset_election_timer().await;
        }
    }

    async fn send_request_vote(&self, address: String, request: RequestVoteRequest) -> Result<RequestVoteResponse, reqwest::Error> {
        let url = format!("{}/raft/request_vote", address);
        
        let response = self.http_client.post(&url)
            .json(&request)
            .send()
            .await?;
            
        response.json().await
    }

    pub async fn become_leader(&self) {
        let term = self.persistent.lock().await.current_term;
        log::info!("👑 Node {} becoming leader for term {}", self.id, term);
        
        *self.state.lock().await = NodeState::Leader;
        *self.current_leader.lock().await = Some(self.id);
        
        // Initialize leader state
        let log_len = self.persistent.lock().await.log.len() as u64;
        let mut leader_state = self.leader_state.lock().await;
        
        for i in 0..self.peers.len() {
            leader_state.next_index[i] = log_len + 1;
            leader_state.match_index[i] = 0;
        }
        drop(leader_state);
        
        // Clone and spawn heartbeat task
        let node_clone = Arc::new(self.clone());
        tokio::spawn(async move {
            node_clone.leader_heartbeat().await;
        });
        
        // Clone and spawn log application task
        let node_clone2 = Arc::new(self.clone());
        tokio::spawn(async move {
            node_clone2.apply_committed_entries().await;
        });
        
    }

    pub async fn handle_request_vote(&self, request: RequestVoteRequest) -> RequestVoteResponse {
        log::info!("🗳️ Node {} received RequestVote from candidate {} for term {}", self.id, request.candidate_id, request.term);
        
        self.reset_election_timer().await;

        let mut persistent = self.persistent.lock().await;

        if request.term < persistent.current_term {
            log::info!("❌ Node {} rejecting vote for {} - term too old ({} < {})", 
                self.id, request.candidate_id, request.term, persistent.current_term);
            let term = persistent.current_term;
            drop(persistent);
            return RequestVoteResponse {
                term,
                vote_granted: false,
            };
        }

        if request.term > persistent.current_term {
            log::info!("📢 Node {} updating term from {} to {}", self.id, persistent.current_term, request.term);
            persistent.current_term = request.term;
            persistent.voted_for = None;
            drop(persistent);
            *self.state.lock().await = NodeState::Follower;
            persistent = self.persistent.lock().await;
        }

        let vote_granted = persistent.voted_for.is_none() || persistent.voted_for == Some(request.candidate_id);
        
        if vote_granted {
            persistent.voted_for = Some(request.candidate_id);
            log::info!("✅ Node {} voted for candidate {} in term {}", self.id, request.candidate_id, request.term);
        } else {
            log::info!("❌ Node {} rejecting vote for {} - already voted for {:?}", 
                self.id, request.candidate_id, persistent.voted_for);
        }

        let term = persistent.current_term;
        drop(persistent);
        
        RequestVoteResponse {
            term,
            vote_granted,
        }
    }
}
