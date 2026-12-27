//! A repeated statement of one unchanged file, after its owner brought the deleted item back to the
//! library.
//!
//! The recorder publishes a revision once. Knowledge deletes what it holds when the owner deletes
//! the item, so it needs the present revision again when the owner brings the item back.

use ratatoskr_notes_contracts::FileChangeKind;
use uuid::Uuid;

use crate::events::FileChange;
use crate::files::{FileRecorder, RecordError, publish};

/// What [`FileRecorder::restate`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restatement {
    /// One `notes.file.changed.v1` with the present revision is in the outbox.
    Stated,
    /// The file is there, but its connection or a rule of the recorder publishes nothing for it now.
    Unavailable,
    /// The file is unknown, of another owner, or left the vault, or its connection was removed.
    NotFound,
}

impl FileRecorder {
    /// Publish the present revision of `file_id` again as an `updated` change, for `owner_id`. The
    /// file and its revisions do not change. Only the connection sequence moves on, as for every
    /// event.
    ///
    /// The rules of [`FileRecorder::record`] hold: the connection is `connecting` or `active`, the
    /// path is not excluded, and the bytes are in the blob root.
    ///
    /// # Errors
    ///
    /// [`RecordError`] when the database fails. Nothing is published then.
    pub async fn restate(&self, owner_id: Uuid, file_id: Uuid) -> Result<Restatement, RecordError> {
        let Some((connection_id, present)) =
            self.database().file_of_owner(owner_id, file_id).await?
        else {
            return Ok(Restatement::NotFound);
        };
        let Some((mut transaction, connection)) =
            self.database().begin_file_change(connection_id).await?
        else {
            // An expired login: its owner still reads the files, but the connection records nothing.
            return Ok(if present {
                Restatement::Unavailable
            } else {
                Restatement::NotFound
            });
        };
        let Some((file, length)) = transaction.file_by_id(file_id).await? else {
            return Ok(Restatement::NotFound);
        };
        // The exclusion of a folder marks its files `deleted`, so it is asked first.
        if self
            .rules(&connection)
            .exclusion(&file.path, length)
            .is_some()
        {
            return Ok(Restatement::Unavailable);
        }
        if !file.present {
            return Ok(Restatement::NotFound);
        }
        if !self.holds(&file.revision).await {
            tracing::error!(%connection_id, "the bytes of a present file are not in the blob root");
            return Ok(Restatement::Unavailable);
        }
        let change = FileChange {
            owner_id: connection.owner_id,
            connection_id,
            file_id,
            connection_sequence: 0,
            kind: FileChangeKind::Updated,
            path: &file.path,
            previous_path: None,
            revision: &file.revision,
            media_type: &file.media_type,
            blob_length: Some(length),
        };
        publish(&mut transaction, change).await?;
        transaction.commit().await?;
        Ok(Restatement::Stated)
    }
}
