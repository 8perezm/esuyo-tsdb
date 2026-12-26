use super::*;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors from the operability surface (metrics listener validation,
/// HTTP serving setup, backup/restore).
#[derive(Debug, thiserror::Error)]
pub enum OpsError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid argument: {0}")]
    Invalid(String),
    #[error("backup verification failed: {0}")]
    Corrupt(String),
}

pub type OpsResult<T> = std::result::Result<T, OpsError>;

pub(super) fn invalid(msg: impl Into<String>) -> OpsError {
    OpsError::Invalid(msg.into())
}

pub(super) fn corrupt(msg: impl Into<String>) -> OpsError {
    OpsError::Corrupt(msg.into())
}

/// Removes a partially built backup *staging* tree on any exit that
/// is not a verified, published success. Both backup paths build
/// into a hidden sibling staging directory (`.<name>.staging-<pid>-…`)
/// and publish with one atomic rename onto the destination only
/// after the staging tree verifies, so the destination itself is
/// never half-written: a graceful failure removes the staging tree,
/// and a SIGKILLed run leaves only the (dead-pid) staging sibling,
/// which the next run sweeps under the destination lock — the
/// destination is never wedged. Disarm after the rename publishes.
pub(super) struct PartialDestGuard {
    staging: PathBuf,
    armed: bool,
}

impl PartialDestGuard {
    pub(super) fn new(staging: &Path) -> Self {
        PartialDestGuard {
            staging: staging.to_path_buf(),
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PartialDestGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let _ = fs::remove_dir_all(&self.staging);
    }
}
/// Provenance marker file name at the root of a backup staging
/// tree (written first, removed before publish; never part of a
/// published backup). See `write_backup_staging_marker`.
pub const BACKUP_STAGING_MARKER_NAME: &str = ".esuyo-backup-in-progress";
/// Magic first line of the staging provenance marker.
pub(super) const BACKUP_STAGING_MARKER_MAGIC: &str = "esuyo-backup-in-progress\t1";
