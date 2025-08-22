use crate::config::{StorageConfig, StorageType};
use crate::error::{DfxError, Result};
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::DynObjectStore;
use std::collections::HashMap;
use std::sync::Arc;
use url::Url;

pub struct StorageRegistry {
    stores: HashMap<String, Arc<DynObjectStore>>,
    default_scheme: String,
}

impl StorageRegistry {
    pub fn new(config: &StorageConfig) -> Result<Self> {
        let mut stores = HashMap::new();
        let default_scheme = match config.default {
            StorageType::Local => "file",
            StorageType::S3 => "s3",
            StorageType::Gcs => "gs",
            StorageType::Azure => "az",
        };

        // Register local filesystem
        if let Some(local_config) = &config.local {
            let local_store = LocalFileSystem::new_with_prefix(&local_config.root_path)
                .map_err(|e| DfxError::Config(format!("Failed to create local store: {}", e)))?;
            stores.insert("file".to_string(), Arc::new(local_store) as Arc<DynObjectStore>);
        } else {
            // Default local store
            let local_store = LocalFileSystem::new();
            stores.insert("file".to_string(), Arc::new(local_store) as Arc<DynObjectStore>);
        }

        // Register S3 if configured
        if let Some(s3_config) = &config.s3 {
            let mut builder = AmazonS3Builder::new();
            
            if let Some(region) = &s3_config.region {
                builder = builder.with_region(region);
            }
            
            if let Some(bucket) = &s3_config.bucket {
                builder = builder.with_bucket_name(bucket);
            }
            
            if let Some(access_key) = &s3_config.access_key_id {
                builder = builder.with_access_key_id(access_key);
            }
            
            if let Some(secret_key) = &s3_config.secret_access_key {
                builder = builder.with_secret_access_key(secret_key);
            }
            
            if let Some(endpoint) = &s3_config.endpoint {
                builder = builder.with_endpoint(endpoint);
            }

            let s3_store = builder.build()
                .map_err(|e| DfxError::Config(format!("Failed to create S3 store: {}", e)))?;
            stores.insert("s3".to_string(), Arc::new(s3_store) as Arc<DynObjectStore>);
            stores.insert("s3a".to_string(), stores.get("s3").unwrap().clone());
        }

        Ok(Self {
            stores,
            default_scheme: default_scheme.to_string(),
        })
    }

    pub fn get_store(&self, url: &str) -> Result<(Arc<DynObjectStore>, object_store::path::Path)> {
        let parsed_url = if url.contains("://") {
            Url::parse(url).map_err(|e| DfxError::Config(format!("Invalid URL: {}", e)))?
        } else {
            // Treat as local file path
            let path = std::path::Path::new(url);
            let absolute_path = if path.is_absolute() {
                path.to_path_buf()
            } else {
                std::env::current_dir()
                    .map_err(|e| DfxError::Io(e))?
                    .join(path)
            };
            
            Url::from_file_path(&absolute_path)
                .map_err(|_| DfxError::Config(format!("Invalid file path: {}", url)))?
        };

        let scheme = parsed_url.scheme();
        let store = self.stores
            .get(scheme)
            .ok_or_else(|| DfxError::Config(format!("Unsupported storage scheme: {}", scheme)))?
            .clone();

        let path = match scheme {
            "file" => {
                // For local files, use the full path
                let file_path = parsed_url.to_file_path()
                    .map_err(|_| DfxError::Config("Invalid file path".to_string()))?;
                object_store::path::Path::from(file_path.to_string_lossy().as_ref())
            }
            "s3" | "s3a" => {
                // For S3, extract bucket and key
                let host = parsed_url.host_str()
                    .ok_or_else(|| DfxError::Config("Missing bucket in S3 URL".to_string()))?;
                let path = parsed_url.path();
                let full_path = format!("{}{}", host, path);
                object_store::path::Path::from(full_path)
            }
            _ => {
                let path = parsed_url.path();
                object_store::path::Path::from(path)
            }
        };

        Ok((store, path))
    }

    pub fn get_store_for_scheme(&self, scheme: &str) -> Option<Arc<DynObjectStore>> {
        self.stores.get(scheme).cloned()
    }

    pub fn default_store(&self) -> Arc<DynObjectStore> {
        self.stores.get(&self.default_scheme).unwrap().clone()
    }
}