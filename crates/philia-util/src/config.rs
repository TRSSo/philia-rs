use std::path::{Path, PathBuf};

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_yaml_ng::Value;

use crate::{PhiliaError, Result};

/// YAML-backed configuration store mirroring `src/util/config.ts`.
///
/// Loads an existing YAML file merged onto default values, enforces optional `keep`
/// overrides, gracefully handles empty or corrupted files, and persists updates via [`Self::save`].
#[derive(Debug, Clone)]
pub struct ConfigStore<T> {
    path: PathBuf,
    data: T,
    keep: Option<Value>,
}

impl<T> ConfigStore<T>
where
    T: Serialize + DeserializeOwned + Clone,
{
    /// Opens or creates a YAML config file at `path` with the given `defaults`.
    pub fn load_or_default(path: impl AsRef<Path>, defaults: T) -> Result<Self> {
        make_config(path, defaults)
    }

    /// Returns an immutable reference to the active configuration.
    pub fn get(&self) -> &T {
        &self.data
    }

    /// Returns a mutable reference to the active configuration.
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.data
    }

    /// Returns the filesystem path of the backing YAML file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Applies a mutation closure to the configuration and immediately persists it to disk.
    pub fn update<F>(&mut self, f: F) -> Result<()>
    where
        F: FnOnce(&mut T),
    {
        f(&mut self.data);
        self.save()
    }

    /// Persists the current configuration to disk as YAML, enforcing any configured `keep` overrides.
    pub fn save(&self) -> Result<()> {
        let mut value = serde_yaml_ng::to_value(&self.data).map_err(|e| {
            PhiliaError::new("ConfigError", format!("Failed to serialize config: {e}"))
        })?;

        if let Some(keep) = &self.keep {
            merge_yaml(&mut value, keep);
        }

        write_yaml(&self.path, &value)
    }

    /// Reloads the configuration from disk, merging onto the current defaults and re-applying `keep`.
    pub fn reload(&mut self) -> Result<()> {
        let reloaded = load_store(&self.path, self.data.clone(), self.keep.clone())?;
        self.data = reloaded.data;
        Ok(())
    }
}

/// Loads or initializes a YAML configuration file at `path` using `defaults`.
pub fn make_config<T>(path: impl AsRef<Path>, defaults: T) -> Result<ConfigStore<T>>
where
    T: Serialize + DeserializeOwned + Clone,
{
    load_store(path.as_ref(), defaults, None)
}

/// Loads or initializes a YAML configuration file at `path` using `defaults` and enforced `keep` overrides.
pub fn make_config_with_keep<T>(
    path: impl AsRef<Path>,
    defaults: T,
    keep: Value,
) -> Result<ConfigStore<T>>
where
    T: Serialize + DeserializeOwned + Clone,
{
    load_store(path.as_ref(), defaults, Some(keep))
}

fn load_store<T>(path: &Path, defaults: T, keep: Option<Value>) -> Result<ConfigStore<T>>
where
    T: Serialize + DeserializeOwned + Clone,
{
    let defaults_yaml = serde_yaml_ng::to_value(&defaults).map_err(|e| {
        PhiliaError::new(
            "ConfigError",
            format!("Failed to serialize default config: {e}"),
        )
    })?;

    let mut merged = defaults_yaml;
    let mut needs_save = false;
    let mut disk_yaml: Option<Value> = None;

    if path.exists() {
        let content = std::fs::read_to_string(path).map_err(|e| {
            PhiliaError::new(
                "ConfigError",
                format!("Failed to read config file {}: {e}", path.display()),
            )
        })?;

        if content.trim().is_empty() {
            needs_save = true;
        } else {
            match serde_yaml_ng::from_str::<Value>(&content) {
                Ok(Value::Null) => {
                    needs_save = true;
                }
                Ok(parsed) => {
                    let mut candidate = merged.clone();
                    merge_yaml(&mut candidate, &parsed);
                    if let Some(keep_val) = &keep {
                        merge_yaml(&mut candidate, keep_val);
                    }
                    // Verify candidate actually deserializes into T; otherwise fall back safely.
                    if serde_yaml_ng::from_value::<T>(candidate.clone()).is_ok() {
                        disk_yaml = Some(parsed);
                        merged = candidate;
                    } else {
                        backup_corrupted_file(path);
                        needs_save = true;
                    }
                }
                Err(_) => {
                    backup_corrupted_file(path);
                    needs_save = true;
                }
            }
        }
    } else {
        needs_save = true;
    }

    if let Some(keep_val) = &keep {
        merge_yaml(&mut merged, keep_val);
    }

    let data: T = serde_yaml_ng::from_value(merged.clone()).map_err(|e| {
        PhiliaError::new(
            "ConfigError",
            format!("Failed to deserialize config {}: {e}", path.display()),
        )
    })?;

    let canonical_yaml = serde_yaml_ng::to_value(&data).map_err(|e| {
        PhiliaError::new(
            "ConfigError",
            format!("Failed to normalize config {}: {e}", path.display()),
        )
    })?;

    if !needs_save {
        let disk_str = disk_yaml
            .as_ref()
            .and_then(|v| serde_yaml_ng::to_string(v).ok())
            .unwrap_or_default();
        let canonical_str = serde_yaml_ng::to_string(&canonical_yaml).unwrap_or_default();
        if disk_str != canonical_str {
            needs_save = true;
        }
    }

    if needs_save {
        write_yaml(path, &canonical_yaml)?;
    }

    Ok(ConfigStore {
        path: path.to_path_buf(),
        data,
        keep,
    })
}

/// Deeply merges `overlay` into `base`. For YAML mappings, keys in `overlay` recursively
/// merge into or replace keys in `base`; for non-mappings, `overlay` replaces `base`.
pub fn merge_yaml(base: &mut Value, overlay: &Value) {
    match (base, overlay) {
        (Value::Mapping(base_map), Value::Mapping(overlay_map)) => {
            for (k, v) in overlay_map {
                match base_map.get_mut(k) {
                    Some(existing) if existing.is_mapping() && v.is_mapping() => {
                        merge_yaml(existing, v);
                    }
                    _ => {
                        base_map.insert(k.clone(), v.clone());
                    }
                }
            }
        }
        (base_val, overlay_val) => {
            *base_val = overlay_val.clone();
        }
    }
}

fn write_yaml(path: &Path, value: &Value) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| {
            PhiliaError::new(
                "ConfigError",
                format!(
                    "Failed to create config directory {}: {e}",
                    parent.display()
                ),
            )
        })?;
    }

    let rendered = serde_yaml_ng::to_string(value).map_err(|e| {
        PhiliaError::new("ConfigError", format!("Failed to encode YAML config: {e}"))
    })?;

    std::fs::write(path, rendered).map_err(|e| {
        PhiliaError::new(
            "ConfigError",
            format!("Failed to write config file {}: {e}", path.display()),
        )
    })
}

fn backup_corrupted_file(path: &Path) {
    let mut backup = path.as_os_str().to_os_string();
    backup.push(".bak");
    let _ = std::fs::copy(path, PathBuf::from(backup));
}
