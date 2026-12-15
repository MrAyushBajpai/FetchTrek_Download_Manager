use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use fetchtrek_types::TaskState;

use crate::db::Database;
use crate::error::PersistenceError;
use crate::repository::{TaskRecord, TaskSegmentRecord};

pub const CLUSTER_SIZE: u64 = 65_536;
pub const CLUSTER_ALIGNMENT_MASK: u64 = !(CLUSTER_SIZE - 1);

#[inline]
pub fn rewind_cursor_to_cluster(current_cursor: u64, range_start: u64) -> u64 {
    let aligned = current_cursor & CLUSTER_ALIGNMENT_MASK;
    std::cmp::max(range_start, aligned)
}

/// Rewinds `current_cursor` by `rewind_bytes`, aligning to 64 KiB when `rewind_bytes == CLUSTER_SIZE`.
#[inline]
pub fn rewind_cursor_with_bytes(current_cursor: u64, range_start: u64, rewind_bytes: u64) -> u64 {
    if rewind_bytes == CLUSTER_SIZE {
        return rewind_cursor_to_cluster(current_cursor, range_start);
    }
    std::cmp::max(range_start, current_cursor.saturating_sub(rewind_bytes))
}

enum ParentDirState {
    Missing,
    Exists,
    Scanned(Vec<(String, PathBuf)>),
}

fn find_task_file_size_with_cache(
    task: &TaskRecord,
    parent_cache: &mut HashMap<PathBuf, ParentDirState>,
) -> Option<u64> {
    let dest_path = Path::new(&task.destination_path);
    let parent = dest_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    if !parent_cache.contains_key(parent) {
        let state = match std::fs::metadata(parent) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => ParentDirState::Missing,
            _ => ParentDirState::Exists,
        };
        parent_cache.insert(parent.to_path_buf(), state);
    }

    if matches!(parent_cache.get(parent), Some(ParentDirState::Missing)) {
        return None;
    }

    // 1. Direct check for default staging file: .fetchtrek_temp_{task_id}.part
    let default_staging = parent.join(format!(".fetchtrek_temp_{}.part", task.id));
    if let Ok(meta) = std::fs::metadata(&default_staging) {
        return Some(meta.len());
    }

    // 2. Scan parent directory once per recovery pass for custom staging pattern .fetchtrek_temp_{task_id}*
    let prefix = format!(".fetchtrek_temp_{}", task.id);
    if let Some(state) = parent_cache.get_mut(parent) {
        if matches!(state, ParentDirState::Exists) {
            let mut staging_entries = Vec::new();
            if let Ok(entries) = std::fs::read_dir(parent) {
                for entry in entries.flatten() {
                    if let Ok(name) = entry.file_name().into_string() {
                        if name.starts_with(".fetchtrek_temp_") {
                            staging_entries.push((name, entry.path()));
                        }
                    }
                }
            }
            *state = ParentDirState::Scanned(staging_entries);
        }

        if let ParentDirState::Scanned(staging_entries) = state {
            for (name, path) in staging_entries {
                if name.starts_with(&prefix) {
                    if let Ok(meta) = std::fs::metadata(path) {
                        return Some(meta.len());
                    }
                }
            }
        }
    }

    // 3. Fallback to final destination path if it exists
    if let Ok(meta) = std::fs::metadata(dest_path) {
        return Some(meta.len());
    }

    None
}

/// Detects the on-disk file size for a task by inspecting its staging file or final destination.
pub fn find_task_file_size(task: &TaskRecord) -> Option<u64> {
    find_task_file_size_with_cache(task, &mut HashMap::new())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredTask {
    pub task: TaskRecord,
    pub segments: Vec<TaskSegmentRecord>,
    pub discarded_tail_bytes: u64,
}

impl Database {
    pub fn recover_interrupted_tasks(&self) -> Result<Vec<RecoveredTask>, PersistenceError> {
        let dirty_wal = self.has_dirty_wal();

        // Wrap full recovery in one outer savepoint so all updates commit in a single WAL transaction.
        self.connection()
            .execute_batch("SAVEPOINT recover_all_sp;")?;

        let res = (|| -> Result<Vec<RecoveredTask>, PersistenceError> {
            // Query interrupted tasks via idx_tasks_status_priority before deciding on PRAGMA quick_check.
            let sql = format!(
                "SELECT {} FROM tasks WHERE status IN (1, 2, 3, 5, 6) ORDER BY priority DESC, created_at ASC",
                crate::repository::TASK_SELECT_COLS
            );
            let tasks: Vec<TaskRecord> = {
                let mut select_stmt = self.connection().prepare(&sql)?;
                let rows = select_stmt
                    .query_map([], crate::repository::map_task_row)?
                    .collect::<Result<Vec<_>, _>>()?;
                rows
            };

            if tasks.is_empty() && !dirty_wal {
                return Ok(Vec::new());
            }

            // Verify B-tree integrity only when crash signs exist (interrupted tasks or non-empty WAL).
            self.quick_check()?;
            self.clear_dirty_wal();

            if tasks.is_empty() {
                return Ok(Vec::new());
            }

            // Prepare statements outside loop for high-throughput recovery
            let mut update_seg_stmt = self.connection().prepare(
                "UPDATE task_segments 
                 SET current_cursor = ?1, status = 0, worker_id = NULL 
                 WHERE task_id = ?2 AND segment_index = ?3",
            )?;

            let mut update_task_stmt = self.connection().prepare(
                "UPDATE tasks 
                 SET status = ?1, downloaded_bytes = ?2, updated_at = ?3 
                 WHERE id = ?4",
            )?;

            let mut recovered = Vec::with_capacity(tasks.len());
            let mut parent_cache = HashMap::new();
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;

            for mut task in tasks {
                let on_disk_len = find_task_file_size_with_cache(&task, &mut parent_cache);
                let mut segments = self.get_segments(task.id)?;
                let mut total_discarded = 0u64;

                for seg in segments.iter_mut() {
                    if seg.status != 3 {
                        let effective_cursor = match on_disk_len {
                            Some(disk_len) if disk_len < seg.current_cursor => disk_len,
                            _ => seg.current_cursor,
                        };
                        let new_cursor =
                            rewind_cursor_to_cluster(effective_cursor, seg.range_start);
                        let discarded = seg.current_cursor.saturating_sub(new_cursor);
                        total_discarded += discarded;

                        seg.current_cursor = new_cursor;
                        seg.status = 0;
                        seg.worker_id = None;

                        update_seg_stmt.execute(rusqlite::params![
                            new_cursor as i64,
                            task.id,
                            seg.segment_index as i32,
                        ])?;
                    }
                }

                let new_downloaded = task.downloaded_bytes.saturating_sub(total_discarded);
                task.status = TaskState::Paused;
                task.downloaded_bytes = new_downloaded;
                task.updated_at = now;

                update_task_stmt.execute(rusqlite::params![
                    TaskState::Paused.as_u8() as i32,
                    new_downloaded as i64,
                    now,
                    task.id,
                ])?;

                recovered.push(RecoveredTask {
                    task,
                    segments,
                    discarded_tail_bytes: total_discarded,
                });
            }

            Ok(recovered)
        })();

        match res {
            Ok(recovered) => {
                self.connection()
                    .execute_batch("RELEASE SAVEPOINT recover_all_sp;")?;
                Ok(recovered)
            }
            Err(e) => {
                let _ = self.connection().execute_batch(
                    "ROLLBACK TO SAVEPOINT recover_all_sp; RELEASE SAVEPOINT recover_all_sp;",
                );
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NewTask;

    #[test]
    fn test_dirty_wal_flag_tracks_uncheckpointed_reopen_and_clears() {
        let mut db_path = std::env::temp_dir();
        let unique = format!(
            "fetchtrek_dirty_wal_unit_{}_{}.sqlite3",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        db_path.push(&unique);

        let cleanup_paths = [
            db_path.clone(),
            PathBuf::from(format!("{}-wal", db_path.display())),
            PathBuf::from(format!("{}-shm", db_path.display())),
        ];
        struct Guard([PathBuf; 3]);
        impl Drop for Guard {
            fn drop(&mut self) {
                for p in &self.0 {
                    let _ = std::fs::remove_file(p);
                }
            }
        }
        let _guard = Guard(cleanup_paths);

        // Fresh DB opens without dirty WAL.
        let db1 = Database::open(&db_path).expect("open db1");
        assert!(!db1.has_dirty_wal());

        // Commit a completed task with autocheckpoint disabled so -wal stays non-empty while open.
        db1.connection()
            .execute_batch("PRAGMA wal_autocheckpoint = 0;")
            .unwrap();
        let mut completed = NewTask::new(
            "uuid-dirty-wal-check",
            "https://example.com/done.bin",
            "/var/tmp/done.bin",
            "done.bin",
            "https",
            1024,
        );
        completed.status = TaskState::Completed;
        db1.create_task(&completed).unwrap();

        // Opening a second connection while -wal has uncheckpointed frames sets has_dirty_wal().
        let db2 = Database::open(&db_path).expect("open db2");
        assert!(db2.has_dirty_wal());
        assert!(db2.recover_interrupted_tasks().unwrap().is_empty());
        assert!(!db2.has_dirty_wal());
        drop(db2);

        // Explicit truncate checkpoint leaves reopening clean (has_dirty_wal() == false).
        db1.connection()
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
        drop(db1);

        let db3 = Database::open(&db_path).expect("open db3");
        assert!(!db3.has_dirty_wal());
        assert!(db3.recover_interrupted_tasks().unwrap().is_empty());
    }
}
