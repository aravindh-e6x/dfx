use config::{Config, ConfigError, File};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct DfxConfig {
    pub server: ServerConfig,
    pub datafusion: DataFusionConfig,
    pub storage: StorageConfig,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ServerConfig {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_workers")]
    pub workers: usize,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct DataFusionConfig {
    #[serde(default = "default_target_partitions")]
    pub target_partitions: usize,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_memory_limit")]
    pub memory_limit_gb: f64,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct StorageConfig {
    #[serde(default = "default_storage_type")]
    pub default: StorageType,
    #[serde(default)]
    pub s3: Option<S3Config>,
    #[serde(default)]
    pub local: Option<LocalConfig>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(rename_all = "lowercase")]
pub enum StorageType {
    Local,
    S3,
    Gcs,
    Azure,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct S3Config {
    pub bucket: Option<String>,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub endpoint: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct LocalConfig {
    pub root_path: String,
}

fn default_host() -> String {
    "0.0.0.0".to_string()
}

fn default_port() -> u16 {
    8080
}

fn default_workers() -> usize {
    4
}

fn default_target_partitions() -> usize {
    8
}

fn default_batch_size() -> usize {
    8192
}

fn default_memory_limit() -> f64 {
    4.0
}

fn default_storage_type() -> StorageType {
    StorageType::Local
}

impl DfxConfig {
    pub fn from_file(path: &Path) -> Result<Self, ConfigError> {
        let config = Config::builder()
            .add_source(File::from(path))
            .add_source(config::Environment::with_prefix("DFX").separator("_"))
            .build()?;

        config.try_deserialize()
    }

    pub fn default() -> Self {
        Self {
            server: ServerConfig {
                host: default_host(),
                port: default_port(),
                workers: default_workers(),
            },
            datafusion: DataFusionConfig {
                target_partitions: default_target_partitions(),
                batch_size: default_batch_size(),
                memory_limit_gb: default_memory_limit(),
            },
            storage: StorageConfig {
                default: StorageType::Local,
                s3: None,
                local: Some(LocalConfig {
                    root_path: "/tmp/dfx".to_string(),
                }),
            },
        }
    }
}