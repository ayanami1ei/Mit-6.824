use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Copy)]
pub(crate) struct MapConfigSnapshot {
    pub(crate) save_interval_ms: u64,
    pub(crate) concurrency_limit: usize,
}

impl Default for MapConfigSnapshot {
    fn default() -> Self {
        Self {
            save_interval_ms: 1000,
            concurrency_limit: 1000,
        }
    }
}
