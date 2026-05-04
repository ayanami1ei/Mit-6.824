use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub(crate) enum WalEntry<Val> {
    Put { key: String, value: Val },
    Del { key: String },
}
