use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
use tracing::{info, warn};

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct State {
    pub last_seen_rowid: i64,
    #[serde(default)]
    pub last_outbound_id: Option<String>,
    /// Apple-epoch timestamp of the most recent `date_read` we've forwarded
    /// as a read-receipt event. Tracked separately from `last_seen_rowid`
    /// because read receipts mutate existing outgoing rows — the primary
    /// ROWID cursor doesn't move when they land.
    #[serde(default)]
    pub last_seen_date_read: i64,
    /// Apple-epoch timestamp of the most recent edit event forwarded.
    #[serde(default)]
    pub last_seen_date_edited: i64,
    /// Apple-epoch timestamp of the most recent unsend event forwarded.
    #[serde(default)]
    pub last_seen_date_retracted: i64,
}

impl State {
    /// Load state from disk. If the file is missing, returns a default state
    /// (caller should initialize last_seen_rowid from chat.db MAX(ROWID)). If
    /// the file exists but is corrupt (malformed JSON, empty, partial write),
    /// logs a warning and returns default — we would rather miss a few
    /// messages than replay every historical message from chat.db.
    pub fn load(path: &Path) -> Self {
        match std::fs::read_to_string(path) {
            Ok(content) if content.trim().is_empty() => {
                warn!(path = %path.display(), "State file is empty, starting fresh");
                Self::default()
            }
            Ok(content) => match serde_json::from_str::<State>(&content) {
                Ok(state) => {
                    info!(
                        last_seen_rowid = state.last_seen_rowid,
                        last_outbound_id = ?state.last_outbound_id,
                        path = %path.display(),
                        "Loaded state"
                    );
                    state
                }
                Err(e) => {
                    warn!(
                        path = %path.display(),
                        error = %e,
                        "State file is corrupt, starting fresh"
                    );
                    Self::default()
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                info!(path = %path.display(), "No state file found, will initialize on first run");
                Self::default()
            }
            Err(e) => {
                warn!(path = %path.display(), error = %e, "Failed to read state file, starting fresh");
                Self::default()
            }
        }
    }

    /// Atomically persist state to disk. Writes to a sibling tmp file,
    /// fsyncs it, then renames over the target. A crash between write and
    /// rename leaves the original state.json untouched.
    pub fn save(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let tmp_path = tmp_path_for(path);
        let content = serde_json::to_string_pretty(self)?;

        {
            let mut f = std::fs::File::create(&tmp_path)?;
            f.write_all(content.as_bytes())?;
            f.sync_all()?;
        }

        std::fs::rename(&tmp_path, path)?;
        Ok(())
    }
}

fn tmp_path_for(path: &Path) -> PathBuf {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    PathBuf::from(tmp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn save_then_load_roundtrips() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        let state = State {
            last_seen_rowid: 42,
            last_outbound_id: Some("row-123".into()),
            last_seen_date_read: 500,
            last_seen_date_edited: 600,
            last_seen_date_retracted: 700,
        };
        state.save(&path).unwrap();
        let loaded = State::load(&path);
        assert_eq!(loaded, state);
    }

    #[test]
    fn legacy_state_without_new_cursors_loads_with_zeros() {
        // A state file written by an older Bridge has only the two
        // original fields — serde defaults cover the three new ones.
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        std::fs::write(
            &path,
            r#"{"last_seen_rowid": 77, "last_outbound_id": "abc"}"#,
        )
        .unwrap();
        let loaded = State::load(&path);
        assert_eq!(loaded.last_seen_rowid, 77);
        assert_eq!(loaded.last_outbound_id.as_deref(), Some("abc"));
        assert_eq!(loaded.last_seen_date_read, 0);
        assert_eq!(loaded.last_seen_date_edited, 0);
        assert_eq!(loaded.last_seen_date_retracted, 0);
    }

    #[test]
    fn save_is_atomic_tmp_cleaned_up() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        let state = State {
            last_seen_rowid: 7,
            last_outbound_id: None,
            ..State::default()
        };
        state.save(&path).unwrap();
        assert!(path.exists());
        assert!(!tmp_path_for(&path).exists(), "tmp file should be renamed");
    }

    #[test]
    fn save_overwrites_existing() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        State {
            last_seen_rowid: 1,
            last_outbound_id: None,
            ..State::default()
        }
        .save(&path)
        .unwrap();
        State {
            last_seen_rowid: 99,
            last_outbound_id: Some("z".into()),
            ..State::default()
        }
        .save(&path)
        .unwrap();
        let loaded = State::load(&path);
        assert_eq!(loaded.last_seen_rowid, 99);
        assert_eq!(loaded.last_outbound_id, Some("z".into()));
    }

    #[test]
    fn load_missing_returns_default() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("does-not-exist.json");
        let loaded = State::load(&path);
        assert_eq!(loaded, State::default());
    }

    #[test]
    fn load_corrupt_file_falls_back_to_default() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        std::fs::write(&path, "{ not valid json").unwrap();
        let loaded = State::load(&path);
        assert_eq!(loaded, State::default());
    }

    #[test]
    fn load_empty_file_falls_back_to_default() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        std::fs::write(&path, "").unwrap();
        let loaded = State::load(&path);
        assert_eq!(loaded, State::default());
    }

    #[test]
    fn load_partial_write_falls_back_to_default() {
        // Simulates crash mid-write: file exists but JSON is truncated.
        let dir = tempdir().unwrap();
        let path = dir.path().join("state.json");
        std::fs::write(&path, r#"{"last_seen_rowid": 42"#).unwrap();
        let loaded = State::load(&path);
        assert_eq!(loaded, State::default());
    }

    #[test]
    fn save_creates_parent_directory() {
        let dir = tempdir().unwrap();
        let nested = dir.path().join("nested/deep/state.json");
        let state = State {
            last_seen_rowid: 5,
            last_outbound_id: None,
            ..State::default()
        };
        state.save(&nested).unwrap();
        assert!(nested.exists());
    }
}
