use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time;
use tracing::info;

use crate::map_parts::inner_map::InnerMap;
use crate::map_parts::map_config::MapConfig;
use crate::map_parts::map_config_snapshot::MapConfigSnapshot;
use crate::map_parts::paths::Paths;
use crate::map_parts::wal_entry::WalEntry;

pub struct Map<Val> {
    name: String,
    inner: Arc<DashMap<String, Val>>,
    file: Arc<Mutex<std::fs::File>>,
    wal: Arc<Mutex<std::fs::File>>,
    keep_task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    config: Arc<Mutex<MapConfig>>,
    concurrency_limit: Arc<Mutex<Arc<Semaphore>>>,
}

impl<Val: Serialize + for<'a> Deserialize<'a> + Clone + fmt::Display + Send + Sync + 'static>
    Map<Val>
{
    fn open_files(name: &str) -> Result<(std::fs::File, std::fs::File), std::io::Error> {
        let paths = Paths::new(name)?;
        let data = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(paths.data)?;
        let wal = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(paths.wal)?;
        Ok((data, wal))
    }

    async fn into_inner(&self) -> InnerMap<Val> {
        let mut inner = HashMap::new();
        for entry in self.inner.iter() {
            inner.insert(entry.key().clone(), entry.value().clone());
        }
        let config = self
            .config
            .lock()
            .map(|value| value.to_snapshot())
            .unwrap_or_default();
        InnerMap {
            name: self.name.clone(),
            inner,
            config,
        }
    }

    async fn to_json(&self) -> Result<String, serde_json::Error> {
        let inner_map = self.into_inner().await;
        serde_json::to_string_pretty(&inner_map)
    }

    async fn append_wal(&self, entry: WalEntry<Val>) {
        let wal = self.wal.clone();
        let _ = tokio::task::spawn_blocking(move || {
            if let Ok(mut wal) = wal.lock() {
                if let Ok(line) = serde_json::to_string(&entry) {
                    let _ = writeln!(wal, "{}", line);
                    let _ = wal.flush();
                }
            }
        })
        .await;
    }

    fn replay_wal(&self) -> Result<(), std::io::Error> {
        let mut wal = self
            .wal
            .lock()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "wal lock"))?;
        wal.seek(SeekFrom::Start(0))?;
        let mut reader = BufReader::new(&mut *wal);
        let mut line = String::new();
        loop {
            line.clear();
            let read = reader.read_line(&mut line)?;
            if read == 0 {
                break;
            }
            let entry: WalEntry<Val> = match serde_json::from_str(line.trim_end()) {
                Ok(value) => value,
                Err(_) => continue,
            };
            match entry {
                WalEntry::Put { key, value } => {
                    self.inner.insert(key, value);
                }
                WalEntry::Del { key } => {
                    self.inner.remove(&key);
                }
            }
        }
        Ok(())
    }

    async fn save_snapshot(&self) {
        if let Ok(json) = self.to_json().await {
            let file = self.file.clone();
            let _ = tokio::task::spawn_blocking(move || {
                if let Ok(mut file) = file.lock() {
                    let _ = file.set_len(0);
                    let _ = file.seek(SeekFrom::Start(0));
                    let _ = write!(file, "{}", json);
                    let _ = file.flush();
                }
            })
            .await;
        }

        self.truncate_wal().await;
    }

    async fn truncate_wal(&self) {
        let wal = self.wal.clone();
        let _ = tokio::task::spawn_blocking(move || {
            if let Ok(mut wal) = wal.lock() {
                let _ = wal.set_len(0);
                let _ = wal.seek(SeekFrom::Start(0));
                let _ = wal.flush();
            }
        })
        .await;
    }

    async fn spawn_keep_map(map: Arc<Self>) {
        let interval = {
            let guard = map.config.lock().map_err(|_| ()).ok();
            guard
                .map(|value| value.save_interval)
                .unwrap_or(Duration::from_secs(1))
        };
        let mut ticker = time::interval(interval);
        let map_ptr = map.clone();
        let mut last_tick = Instant::now();
        let task = tokio::spawn(async move {
            loop {
                ticker.tick().await;
                let now = Instant::now();
                let elapsed = now.duration_since(last_tick);
                last_tick = now;
                info!("map: {} keep interval: {:?}", map_ptr.name, elapsed);
                map_ptr.save_snapshot().await;
            }
        });
        let mut guard = map.keep_task.lock().await;
        *guard = Some(task);
    }

    pub async fn new(name: &str) -> Result<Arc<Self>, std::io::Error> {
        info!("map: {} is created", name);
        let (file, wal) = Self::open_files(name)?;
        let config = MapConfig::from_snapshot(MapConfigSnapshot::default());
        let ptr = Arc::new(Self {
            name: name.to_string(),
            inner: Arc::new(DashMap::new()),
            file: Arc::new(Mutex::new(file)),
            wal: Arc::new(Mutex::new(wal)),
            keep_task: tokio::sync::Mutex::new(None),
            config: Arc::new(Mutex::new(config)),
            concurrency_limit: Arc::new(Mutex::new(Arc::new(Semaphore::new(1000)))),
        });
        Self::spawn_keep_map(ptr.clone()).await;
        Ok(ptr)
    }

    pub async fn open(name: &str) -> Result<Arc<Self>, std::io::Error> {
        let inner = InnerMap::from_snapshot(name).await?;
        info!("map: {} is opened", name);
        let (file, wal) = Self::open_files(&inner.name)?;
        let config = MapConfig::from_snapshot(inner.config);

        let ptr = Arc::new(Self {
            name: inner.name,
            inner: Arc::new(DashMap::from_iter(inner.inner)),
            file: Arc::new(Mutex::new(file)),
            wal: Arc::new(Mutex::new(wal)),
            keep_task: tokio::sync::Mutex::new(None),
            config: Arc::new(Mutex::new(config)),
            concurrency_limit: Arc::new(Mutex::new(Arc::new(Semaphore::new(1000)))),
        });
        let _ = ptr.replay_wal();
        Self::spawn_keep_map(ptr.clone()).await;
        Ok(ptr)
    }

    pub async fn set_save_interval(&self, interval: Duration) {
        if let Ok(mut guard) = self.config.lock() {
            guard.save_interval = interval;
        }
    }

    pub fn set_concurrency_limit(&self, limit: usize) {
        if let Ok(mut guard) = self.config.lock() {
            guard.concurrency_limit = limit.max(1);
        }
        if let Ok(mut guard) = self.concurrency_limit.lock() {
            *guard = Arc::new(Semaphore::new(limit.max(1)));
        }
    }

    async fn acquire_permit(&self) -> tokio::sync::OwnedSemaphorePermit {
        let semaphore = self
            .concurrency_limit
            .lock()
            .map(|value| value.clone())
            .unwrap_or_else(|_| Arc::new(Semaphore::new(1000)));
        semaphore.acquire_owned().await.unwrap()
    }

    pub async fn insert(&self, key: &String, val: &Val) {
        let _permit = self.acquire_permit().await;
        info!(
            "key: {}, val: {} are inserted into map: {}",
            key, val, self.name
        );
        self.append_wal(WalEntry::Put {
            key: key.clone(),
            value: val.clone(),
        })
        .await;
        self.inner.insert(key.clone(), val.clone());
    }

    pub async fn get(&self, key: &String) -> Option<Val> {
        let _permit = self.acquire_permit().await;
        info!("map: {} get by key: {}", self.name, key);
        self.inner.get(key).map(|value| value.clone())
    }

    pub async fn delete(&self, key: &String) {
        let _permit = self.acquire_permit().await;
        info!("map: {} delete key: {}", self.name, key);
        self.append_wal(WalEntry::Del { key: key.clone() }).await;
        self.inner.remove(key);
    }

    pub async fn close(&self) {
        if let Some(handle) = self.keep_task.lock().await.take() {
            handle.abort();
        }

        self.save_snapshot().await;
    }
}
