use std::hint::black_box;
use std::sync::Once;
use std::time::Duration;

use single_kv::{init_log, map::Map};

static INIT: Once = Once::new();

fn init_logging() {
    INIT.call_once(|| {
        let _ = init_log();
    });
}

fn temp_name(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("single_kv_{}_{}.json", name, nanos)
}

fn config_path(name: &str) -> std::path::PathBuf {
    let mut path = std::env::current_dir().unwrap();
    path.push("config");
    path.push(name);
    path
}

#[tokio::test]
async fn recover() {
    init_logging();
    let name = temp_name("recover");

    let map = Map::<String>::new(&name).await.unwrap();
    map.insert(&"k1".to_string(), &"v1".to_string()).await;
    map.insert(&"k2".to_string(), &"v2".to_string()).await;
    map.close().await;

    let map = Map::<String>::open(&name).await.unwrap();
    assert_eq!(map.get(&"k1".to_string()).await, Some("v1".to_string()));
    assert_eq!(map.get(&"k2".to_string()).await, Some("v2".to_string()));
    map.close().await;

    let _ = std::fs::remove_file(config_path(&name));
}

#[tokio::test]
async fn broken() {
    init_logging();
    let name = temp_name("broken");
    let path = config_path(&name);
    let _ = std::fs::write(&path, "{\"name\":\"x\",\"inner\":{");

    let res = Map::<String>::open(&name).await;
    assert!(res.is_err());

    let _ = std::fs::remove_file(path);
}

#[tokio::test]
async fn rw() {
    init_logging();
    let name = temp_name("rw");

    let map = Map::<String>::new(&name).await.unwrap();
    map.insert(&"k".to_string(), &"v".to_string()).await;
    assert_eq!(map.get(&"k".to_string()).await, Some("v".to_string()));
    map.delete(&"k".to_string()).await;
    assert_eq!(map.get(&"k".to_string()).await, None);
    map.close().await;

    let _ = std::fs::remove_file(config_path(&name));
}

#[tokio::test]
async fn concurrent_rw() {
    const SAME_TIME_TASKS:usize = 1000;
    const TASKS: u32 = 100_0000;
    const WORK_ITERS: u64 = 1;

    let _ = std::fs::read_dir("logs");
    init_logging();
    let name = "concurrent.json".to_string();

    let map = Map::<String>::new(&name).await.unwrap();
    let limit = std::sync::Arc::new(tokio::sync::Semaphore::new(SAME_TIME_TASKS));
    let mut tasks = Vec::new();
    for i in 0..TASKS {
        let permit = limit.clone().acquire_owned().await.unwrap();
        let map = map.clone();
        tasks.push(tokio::spawn(async move {
            let _permit = permit;
            let key = format!("k{}", i);
            let val = format!("v{}", i);
            map.insert(&key, &val).await;
            let got = map.get(&key).await;
            assert_eq!(got, Some(val));
            let mut acc = 0u64;
            for n in 0..WORK_ITERS {
                acc = acc.wrapping_add((n ^ i as u64).wrapping_mul(31));
            }
            black_box(acc);
            //tokio::time::sleep(Duration::from_millis(2)).await;
            //map.delete(&key).await;
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    map.close().await;

    //let _ = std::fs::remove_file(config_path(&name));
}

#[tokio::test]
async fn periodic_save() {
    init_logging();
    let name = temp_name("periodic");

    let map = Map::<String>::new(&name).await.unwrap();
    map.insert(&"k".to_string(), &"v".to_string()).await;

    tokio::time::sleep(Duration::from_secs(6)).await;
    map.close().await;

    let map = Map::<String>::open(&name).await.unwrap();
    assert_eq!(map.get(&"k".to_string()).await, Some("v".to_string()));
    map.close().await;

    let _ = std::fs::remove_file(config_path(&name));
}
