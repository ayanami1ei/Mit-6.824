use std::path::PathBuf;

pub(crate) struct Paths {
    pub(crate) data: PathBuf,
    pub(crate) wal: PathBuf,
}

impl Paths {
    pub(crate) fn new(name: &str) -> std::io::Result<Self> {
        let mut base = std::env::current_dir()?;
        base.push("config");
        std::fs::create_dir_all(&base)?;

        let mut data = base.clone();
        data.push(name);

        let mut wal = base;
        wal.push(format!("{}.wal", name));

        Ok(Self { data, wal })
    }
}
