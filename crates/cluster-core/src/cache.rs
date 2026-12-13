use crate::model::ClusterSnapshot;
use anyhow::Context;
use std::path::{Path, PathBuf};

/// Atomic local disk cache of the last known `ClusterSnapshot`.
/// Keeps the data plane (Pingora + existing containers) serving traffic
/// seamlessly if PlanetScale Postgres is temporarily unreachable.
#[derive(Debug, Clone)]
pub struct LocalSnapshotCache {
    path: PathBuf,
}

impl LocalSnapshotCache {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn save(&self, snapshot: &ClusterSnapshot) -> anyhow::Result<()> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating cache dir {}", parent.display()))?;
        }
        let tmp = self.path.with_extension("json.tmp");
        // Compact JSON: the cache is rewritten on every revision change and never read by people.
        let bytes = serde_json::to_vec(snapshot)?;
        // The snapshot carries service env values, so only root may read it. Flush the file
        // and the directory entry so a power loss never leaves an empty cache behind, which
        // would lose the "keep serving while Postgres is down" fallback on the next boot.
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        let mut file = opts
            .open(&tmp)
            .with_context(|| format!("writing temp snapshot {}", tmp.display()))?;
        std::io::Write::write_all(&mut file, &bytes)
            .and_then(|()| file.sync_all())
            .with_context(|| format!("writing temp snapshot {}", tmp.display()))?;
        drop(file);
        std::fs::rename(&tmp, &self.path)
            .with_context(|| format!("renaming snapshot to {}", self.path.display()))?;
        #[cfg(unix)]
        if let Some(parent) = self.path.parent()
            && let Ok(dir) = std::fs::File::open(parent)
        {
            let _ = dir.sync_all();
        }
        Ok(())
    }

    pub fn load(&self) -> anyhow::Result<Option<ClusterSnapshot>> {
        if !self.path.exists() {
            return Ok(None);
        }
        let bytes = std::fs::read(&self.path)
            .with_context(|| format!("reading snapshot {}", self.path.display()))?;
        let snapshot: ClusterSnapshot = serde_json::from_slice(&bytes)
            .with_context(|| format!("decoding snapshot {}", self.path.display()))?;
        Ok(Some(snapshot))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn roundtrip_atomic_cache() {
        let dir = std::env::temp_dir().join(format!("cluster-cache-{}", uuid::Uuid::new_v4()));
        let cache = LocalSnapshotCache::new(dir.join("snapshot.json"));
        assert!(cache.load().unwrap().is_none());

        let snap = ClusterSnapshot {
            revision: 42,
            captured_at: Utc::now(),
            nodes: vec![],
            services: vec![],
            instances: vec![],
            routes: vec![],
        };
        cache.save(&snap).unwrap();
        let loaded = cache.load().unwrap().unwrap();
        assert_eq!(loaded.revision, 42);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
