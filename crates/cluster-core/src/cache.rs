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
        let bytes = serde_json::to_vec_pretty(snapshot)?;
        std::fs::write(&tmp, bytes)
            .with_context(|| format!("writing temp snapshot {}", tmp.display()))?;
        std::fs::rename(&tmp, &self.path)
            .with_context(|| format!("renaming snapshot to {}", self.path.display()))?;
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
