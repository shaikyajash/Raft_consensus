use crate::store::RaftNode;
use crate::types::{
    AppendEntriesRequest, AppendEntriesResponse, ClientRequest, ClientResponse, NodeState,
    NodeStatus, RequestVoteRequest, RequestVoteResponse,
};
use axum::{
    extract::{Path, State},
    Json,
};
use std::sync::Arc;

pub type AppState = Arc<RaftNode>;

// CLIENT API ENDPOINTS
pub async fn get_key(State(node): State<AppState>, Path(key): Path<u64>) -> Json<ClientResponse> {
    log::info!("📖 GET request for key: {}", key);

    match node.kv_store.get(key).await {
        Some(value) => Json(ClientResponse {
            success: true,
            value: Some(value),
        }),
        None => Json(ClientResponse {
            success: false,
            value: None,
        }),
    }
}

pub async fn set_key(
    State(node): State<AppState>,
    Json(request): Json<ClientRequest>,
) -> Json<ClientResponse> {
    log::info!("✏️ SET request: {} = {}", request.key, request.value);

    // Check if this node is the leader
    let state = node.state.lock().await.clone();
    if state != NodeState::Leader {
        log::warn!("❌ Not the leader - attempting to forward to leader");

        // Try to forward to leader
        if let Some(leader_addr) = node.get_leader_address().await {
            log::info!("🔀 Forwarding request to leader at {}", leader_addr);

            // Forward the request to the leader
            match node
                .http_client
                .post(format!("{}/client/set", leader_addr))
                .json(&request)
                .send()
                .await
            {
                Ok(response) => match response.json::<ClientResponse>().await {
                    Ok(leader_response) => {
                        log::info!("✅ Forwarded successfully to leader");
                        return Json(leader_response);
                    }
                    Err(e) => {
                        log::error!("❌ Failed to parse leader response: {}", e);
                    }
                },
                Err(e) => {
                    log::error!("❌ Failed to forward to leader: {}", e);
                }
            }
        }

        return Json(ClientResponse {
            success: false,
            value: Some("Not the leader and cannot forward".to_string()),
        });
    }
    drop(state);

    // Add to Raft log
    match node
        .client_request(request.key, request.value.clone())
        .await
    {
        Ok(_) => {
            log::info!("✅ Write accepted by leader");
            Json(ClientResponse {
                success: true,
                value: Some("Write accepted, will be replicated".to_string()),
            })
        }
        Err(e) => {
            log::error!("❌ Write failed: {}", e);
            Json(ClientResponse {
                success: false,
                value: Some(e),
            })
        }
    }
}

pub async fn status(State(node): State<AppState>) -> Json<NodeStatus> {
    let state = node.state.lock().await;
    let term = node.persistent.lock().await.current_term;

    Json(NodeStatus {
        id: node.id,
        state: state.clone(),
        term,
    })
}

// RAFT API ENDPOINTS
pub async fn append_entries(
    State(node): State<AppState>,
    Json(request): Json<AppendEntriesRequest>,
) -> Json<AppendEntriesResponse> {
    let response = node.handle_append_entries(request).await;
    Json(response)
}

pub async fn request_vote(
    State(node): State<AppState>,
    Json(request): Json<RequestVoteRequest>,
) -> Json<RequestVoteResponse> {
    let response = node.handle_request_vote(request).await;
    Json(response)
}
