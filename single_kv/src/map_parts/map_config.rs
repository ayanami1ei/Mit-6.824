use std::time::Duration;

use crate::map_parts::map_config_snapshot::MapConfigSnapshot;

#[derive(Clone, Copy)]
pub(crate) struct MapConfig {
    pub(crate) save_interval: Duration,
    pub(crate) concurrency_limit: usize,
}

impl MapConfig {
    pub(crate) fn from_snapshot(snapshot: MapConfigSnapshot) -> Self {
        Self {
            save_interval: Duration::from_millis(snapshot.save_interval_ms.max(1)),
            concurrency_limit: snapshot.concurrency_limit.max(1),
        }
    }

    pub(crate) fn to_snapshot(self) -> MapConfigSnapshot {
        MapConfigSnapshot {
            save_interval_ms: self.save_interval.as_millis() as u64,
            concurrency_limit: self.concurrency_limit,
        }
    }
}
