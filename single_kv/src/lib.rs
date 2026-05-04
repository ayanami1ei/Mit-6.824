use std::sync::OnceLock;

use tracing_appender::rolling;
use tracing_subscriber::fmt;

pub mod error;
pub mod map;
pub mod map_parts;

static LOG_GUARD: OnceLock<tracing_appender::non_blocking::WorkerGuard> = OnceLock::new();
pub fn init_log() {
    let file_appender = rolling::daily("logs", "kv.log");
    let (writer, guard) = tracing_appender::non_blocking(file_appender);

    let subscriber = fmt().with_writer(writer).with_target(false).finish();

    tracing::subscriber::set_global_default(subscriber).unwrap();

    LOG_GUARD.get_or_init(|| guard);
}
