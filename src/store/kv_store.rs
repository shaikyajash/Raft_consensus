use std::sync::Arc;
use tokio::sync::RwLock;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct KVStore {
    data: Arc<RwLock<HashMap<u64, String>>>,
}

impl KVStore {
    pub fn new() -> Self {
        Self {
            data: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn get(&self, key: u64) -> Option<String> {
        let data = self.data.read().await;
        data.get(&key).cloned()
    }

    pub async fn set(&self, key: u64, value: String) {
        let mut data = self.data.write().await;
        data.insert(key, value);
    }
}