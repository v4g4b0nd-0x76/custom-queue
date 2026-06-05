use serde::Deserialize;

#[derive(Deserialize)]
pub struct Conf {
    pub connection_mode: ConnectionMode,
    pub listening_ports: Vec<usize>,
    pub max_connection: usize,
    pub storage_conf: StorageConf,
}

#[derive(Deserialize)]
pub struct StorageConf {
    pub engine_type: EngineType,
    pub pre_alloc_buffs: usize,
    pub pre_alloc_buff_size: usize,
    pub hierarchy_level: usize,
    pub snapshot: SnapshotConf,
}

#[derive(Deserialize)]
pub enum EngineType {
    TieredPool,
    Arena,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotConf {
    EveryMinutes(usize), // for every usize minites
    EverySeconds(usize), // for every usize minites
    OnShutDown,
    Never,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConnectionMode {
    TCP,
    UDP,
}

pub async fn load_conf() -> anyhow::Result<Conf> {
    let conf_str = tokio::fs::read_to_string("conf.toml").await?;
    let conf: Conf = toml::from_str(&conf_str)?;
    Ok(conf)
}
