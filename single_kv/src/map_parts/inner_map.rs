use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::map_parts::map_config_snapshot::MapConfigSnapshot;
use crate::map_parts::paths::Paths;

#[derive(Serialize, Deserialize)]
pub(crate) struct InnerMap<Val> {
    pub(crate) name: String,
    pub(crate) inner: HashMap<String, Val>,
    #[serde(default)]
    pub(crate) config: MapConfigSnapshot,
}

impl<Val: for<'a> Deserialize<'a>> InnerMap<Val> {
    pub(crate) async fn from_snapshot(name: &str) -> Result<Self, std::io::Error> {
        let paths = Paths::new(name)?;
        match std::fs::File::open(paths.data) {
            Ok(file) => {
                let json = std::io::read_to_string(file)?;
                let inner = serde_json::from_str::<InnerMap<Val>>(&json)?;
                Ok(inner)
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(InnerMap {
                name: name.to_string(),
                inner: HashMap::new(),
                config: MapConfigSnapshot::default(),
            }),
            Err(err) => Err(err),
        }
    }
}
