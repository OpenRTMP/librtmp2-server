//! Durable-state coordinator: standalone SQLite vs Raft-backed cluster.

use std::sync::Arc;

use crate::db::{Db, Stream, StreamAddError, StreamViewer, ViewerDeleteResult};

#[cfg(feature = "cluster")]
use crate::cluster::ClusterManager;

/// Marker prefixed to a cluster write whose outcome is unknown: the request
/// was put on the wire (or handed to Raft), so it may still commit even though
/// the caller saw an error. Callers must reconcile instead of reporting a
/// definite failure.
#[cfg(feature = "cluster")]
pub(crate) const AMBIGUOUS_CLUSTER_WRITE_PREFIX: &str = "write outcome unknown: ";

/// Result of a durable mutation routed through [`StateCoordinator`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoordError {
    Duplicate,
    NotFound,
    Conflict,
    Db,
    #[cfg(feature = "cluster")]
    Cluster(String),
}

impl CoordError {
    /// True when a cluster write may have committed despite the error.
    pub fn cluster_write_may_have_committed(&self) -> bool {
        #[cfg(feature = "cluster")]
        {
            matches!(
                self,
                CoordError::Cluster(msg)
                    if msg.starts_with(AMBIGUOUS_CLUSTER_WRITE_PREFIX)
            )
        }
        #[cfg(not(feature = "cluster"))]
        {
            false
        }
    }
}

impl std::fmt::Display for CoordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CoordError::Duplicate => write!(f, "duplicate"),
            CoordError::NotFound => write!(f, "not found"),
            CoordError::Conflict => write!(f, "conflict"),
            CoordError::Db => write!(f, "db error"),
            #[cfg(feature = "cluster")]
            CoordError::Cluster(msg) => write!(f, "cluster error: {msg}"),
        }
    }
}

impl std::error::Error for CoordError {}

impl From<StreamAddError> for CoordError {
    fn from(value: StreamAddError) -> Self {
        match value {
            StreamAddError::Duplicate => CoordError::Duplicate,
            StreamAddError::Db => CoordError::Db,
        }
    }
}

/// Routes durable stream/viewer/token/ownership mutations.
///
/// Reads always go through the local [`Db`]. When clustering is disabled
/// (or the `cluster` feature is not compiled), this is a thin wrapper around
/// direct DB calls so standalone behavior stays unchanged.
pub enum StateCoordinator {
    Standalone(Arc<Db>),
    #[cfg(feature = "cluster")]
    Cluster(Arc<ClusterManager>),
}

impl StateCoordinator {
    pub fn standalone(db: Arc<Db>) -> Self {
        StateCoordinator::Standalone(db)
    }

    #[cfg(feature = "cluster")]
    pub fn cluster(manager: Arc<ClusterManager>) -> Self {
        StateCoordinator::Cluster(manager)
    }

    /// Local DB handle for reads (and for bridge session rows).
    pub fn db(&self) -> &Arc<Db> {
        match self {
            StateCoordinator::Standalone(db) => db,
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.db(),
        }
    }

    /// Returns the default viewer created alongside the stream, so callers can
    /// build a response without a local read that may lag behind the write on
    /// a cluster follower.
    pub fn create_stream(&self, stream: &Stream) -> Result<StreamViewer, CoordError> {
        match self {
            StateCoordinator::Standalone(db) => db.stream_add(stream).map_err(Into::into),
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.create_stream(stream),
        }
    }

    pub fn begin_delete_stream(&self, id: &str) -> Result<(), CoordError> {
        self.begin_delete_stream_expecting(id, None, None)
    }

    /// Begin a delete that only applies while the row still has the identity
    /// the caller captured when the delete was accepted.
    pub fn begin_delete_stream_expecting(
        &self,
        id: &str,
        expected_created_at: Option<i64>,
        expected_delete_token: Option<String>,
    ) -> Result<(), CoordError> {
        match self {
            StateCoordinator::Standalone(db) => {
                match db.stream_disable_expecting(
                    id,
                    expected_created_at,
                    expected_delete_token.as_deref(),
                ) {
                    Some(crate::db::StreamDisableOutcome::Disabled) => Ok(()),
                    Some(crate::db::StreamDisableOutcome::Missing) => Err(CoordError::NotFound),
                    Some(crate::db::StreamDisableOutcome::Stale) => Err(CoordError::Conflict),
                    None => Err(CoordError::Db),
                }
            }
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => {
                mgr.begin_delete_stream_expecting(id, expected_created_at, expected_delete_token)
            }
        }
    }

    pub fn finalize_delete_stream(&self, id: &str) -> Result<(), CoordError> {
        match self {
            StateCoordinator::Standalone(db) => match db.stream_delete_if_pending(id) {
                Some(true) => Ok(()),
                // `Some(false)` means "not deleted": either the row is gone
                // (NotFound) or it still exists with pending_delete=0
                // (Conflict — the delete rolled back or never began).
                Some(false) => match db.stream_get(id) {
                    crate::db::DbLookup::Missing => Err(CoordError::NotFound),
                    crate::db::DbLookup::Failed => Err(CoordError::Db),
                    crate::db::DbLookup::Ok(_) => Err(CoordError::Conflict),
                },
                None => Err(CoordError::Db),
            },
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.finalize_delete_stream(id),
        }
    }

    pub fn set_stream_enabled(&self, id: &str, enabled: bool) -> Result<(), CoordError> {
        match self {
            StateCoordinator::Standalone(db) => {
                if db.stream_set_enabled(id, enabled) {
                    Ok(())
                } else {
                    match db.stream_get(id) {
                        crate::db::DbLookup::Missing => Err(CoordError::NotFound),
                        _ => Err(CoordError::Db),
                    }
                }
            }
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.set_stream_enabled(id, enabled),
        }
    }

    /// Disable (or enable) without clearing `pending_delete`, so the marker a
    /// restart needs to finish a half-done delete survives the delete fallback.
    pub fn set_stream_enabled_preserving_pending_delete(
        &self,
        id: &str,
        enabled: bool,
    ) -> Result<(), CoordError> {
        match self {
            StateCoordinator::Standalone(db) => {
                if db.stream_set_enabled_preserving_pending_delete(id, enabled) {
                    Ok(())
                } else {
                    match db.stream_get(id) {
                        crate::db::DbLookup::Missing => Err(CoordError::NotFound),
                        _ => Err(CoordError::Db),
                    }
                }
            }
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => {
                mgr.set_stream_enabled_preserving_pending_delete(id, enabled)
            }
        }
    }

    pub fn create_viewer(&self, viewer: &StreamViewer) -> Result<(), CoordError> {
        match self {
            StateCoordinator::Standalone(db) => match db.viewer_add(viewer) {
                Ok(()) => Ok(()),
                Err(crate::db::ViewerAddError::Duplicate) => Err(CoordError::Duplicate),
                Err(crate::db::ViewerAddError::ParentUnavailable) => Err(CoordError::Conflict),
                Err(crate::db::ViewerAddError::Db) => Err(CoordError::Db),
            },
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.create_viewer(viewer),
        }
    }

    pub fn delete_viewer(&self, stream_id: &str, viewer_id: &str) -> Result<(), CoordError> {
        match self {
            StateCoordinator::Standalone(db) => {
                match db.viewer_delete_if_not_last(stream_id, viewer_id) {
                    ViewerDeleteResult::Deleted => Ok(()),
                    ViewerDeleteResult::NotFound => Err(CoordError::NotFound),
                    ViewerDeleteResult::LastRemaining => Err(CoordError::Conflict),
                    ViewerDeleteResult::DbError => Err(CoordError::Db),
                }
            }
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.delete_viewer(stream_id, viewer_id),
        }
    }

    pub fn set_api_token(&self, token: &str) -> Result<(), CoordError> {
        match self {
            // `token_set` only writes when no non-empty token is stored yet, so
            // `Ok(false)` means the rotation did not happen: report it instead
            // of claiming success.
            StateCoordinator::Standalone(db) => match db.token_set(token) {
                Ok(true) => Ok(()),
                Ok(false) => Err(CoordError::Conflict),
                Err(_) => Err(CoordError::Db),
            },
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.set_api_token(token),
        }
    }

    pub fn acquire_stream_owner(
        &self,
        stream_id: &str,
        node_id: u64,
        epoch: u64,
        acquired_at: i64,
    ) -> Result<u64, CoordError> {
        match self {
            // Standalone has no multi-node fencing; accept immediately.
            StateCoordinator::Standalone(_) => {
                let _ = (stream_id, node_id, acquired_at);
                Ok(epoch)
            }
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => {
                mgr.acquire_stream_owner(stream_id, node_id, epoch, acquired_at)
            }
        }
    }

    pub fn release_stream_owner(&self, stream_id: &str, epoch: u64) -> Result<(), CoordError> {
        match self {
            StateCoordinator::Standalone(_) => {
                let _ = (stream_id, epoch);
                Ok(())
            }
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.release_stream_owner(stream_id, epoch),
        }
    }

    pub fn release_owners_for_node(&self, node_id: u64) -> Result<(), CoordError> {
        match self {
            StateCoordinator::Standalone(_) => {
                let _ = node_id;
                Ok(())
            }
            #[cfg(feature = "cluster")]
            StateCoordinator::Cluster(mgr) => mgr.release_owners_for_node(node_id),
        }
    }

    #[cfg(feature = "cluster")]
    pub fn cluster_manager(&self) -> Option<&Arc<ClusterManager>> {
        match self {
            StateCoordinator::Cluster(mgr) => Some(mgr),
            StateCoordinator::Standalone(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Db, Stream};

    fn sample_stream(id: &str) -> Stream {
        Stream {
            id: id.to_string(),
            name: format!("Stream {id}"),
            app: "live".to_string(),
            publish_key: format!("pub_{id}_key_with_sufficient_length_here"),
            play_key: format!("play_{id}_key_with_sufficient_length_here"),
            stats_key: format!("st_{id}_key_with_sufficient_length_here"),
            enabled: true,
            created_at: 0,
        }
    }

    fn sample_viewer(stream_id: &str, id: &str, play_key: &str) -> StreamViewer {
        StreamViewer {
            id: id.to_string(),
            stream_id: stream_id.to_string(),
            name: "Guest".to_string(),
            play_key: crate::keygen::test_pad_access_key(play_key),
            enabled: true,
            created_at: 0,
        }
    }

    #[test]
    fn create_viewer_maps_pending_delete_parent_to_conflict() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let coordinator = StateCoordinator::standalone(Arc::clone(&db));
        db.stream_add(&sample_stream("sv")).unwrap();
        assert_eq!(db.stream_disable("sv"), Some(true));

        let viewer = sample_viewer("sv", "viewer_pending", "viewer_pending_key");
        assert_eq!(
            coordinator.create_viewer(&viewer),
            Err(CoordError::Conflict),
            "a viewer for a mid-delete parent must be a conflict, not a db error"
        );
    }

    #[test]
    fn create_viewer_succeeds_for_a_live_parent() {
        let db = Arc::new(Db::open(":memory:").unwrap());
        let coordinator = StateCoordinator::standalone(Arc::clone(&db));
        db.stream_add(&sample_stream("svlive")).unwrap();

        let viewer = sample_viewer("svlive", "viewer_live", "viewer_live_key");
        assert_eq!(coordinator.create_viewer(&viewer), Ok(()));
        assert_eq!(db.viewer_list("svlive").len(), 2);
    }
}
