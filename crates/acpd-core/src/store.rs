//! Single-writer batched WAL SQLite + FTS5 persistence store for `acpd-core`.
//!
//! All writes are serialized through a dedicated OS thread owning the `rusqlite::Connection`
//! with `PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;`, eliminating `SQLITE_BUSY`
//! contention and never blocking Tokio executor threads.

use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension};
use tokio::sync::{mpsc, oneshot};

use crate::error::{AcpdError, Result};
use crate::hub::{ProjectRecord, SessionHeader, SessionSearchHit, TranscriptEntry};
use crate::reducer::SessionState;

/// Per-provider ACP session affinity persisted for 3-tier cold resume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderAffinity {
    pub session_id: String,
    pub agent_id: String,
    pub acp_session_id: String,
    pub synced_entry_count: u64,
}

enum DbCommand {
    UpsertProject {
        project: ProjectRecord,
        reply: oneshot::Sender<Result<()>>,
    },
    RemoveProject {
        project_id: String,
        reply: oneshot::Sender<Result<()>>,
    },
    ListProjects {
        reply: oneshot::Sender<Result<Vec<ProjectRecord>>>,
    },
    SaveSession {
        state: Box<SessionState>,
        reply: oneshot::Sender<Result<()>>,
    },
    ListSessionHeaders {
        reply: oneshot::Sender<Result<Vec<SessionHeader>>>,
    },
    LoadSessionState {
        session_id: String,
        reply: oneshot::Sender<Result<Option<SessionState>>>,
    },
    SaveAffinity {
        affinity: ProviderAffinity,
        reply: oneshot::Sender<Result<()>>,
    },
    LoadAffinity {
        session_id: String,
        agent_id: String,
        reply: oneshot::Sender<Result<Option<ProviderAffinity>>>,
    },
    SearchFts {
        query: String,
        limit: usize,
        reply: oneshot::Sender<Result<Vec<SessionSearchHit>>>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

/// Async handle to the single-writer WAL SQLite + FTS5 actor.
#[derive(Clone)]
pub struct SqliteStore {
    tx: mpsc::Sender<DbCommand>,
}

impl SqliteStore {
    /// Opens (or creates) a WAL SQLite database at `path`.
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|source| AcpdError::Io {
                    path: parent.to_path_buf(),
                    source,
                })?;
            }
        }
        let conn = Connection::open(path).map_err(|e| AcpdError::Database(e.to_string()))?;
        init_schema(&conn, true)?;
        Ok(Self::spawn_actor(conn))
    }

    /// Opens an in-memory SQLite database (with FTS5 enabled) for tests and ephemeral runs.
    pub fn in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory().map_err(|e| AcpdError::Database(e.to_string()))?;
        init_schema(&conn, false)?;
        Ok(Self::spawn_actor(conn))
    }

    fn spawn_actor(mut conn: Connection) -> Self {
        let (tx, mut rx) = mpsc::channel::<DbCommand>(256);
        std::thread::Builder::new()
            .name("acpd-sqlite-writer".to_string())
            .spawn(move || {
                while let Some(cmd) = rx.blocking_recv() {
                    match cmd {
                        DbCommand::UpsertProject { project, reply } => {
                            let _ = reply.send(db_upsert_project(&conn, &project));
                        }
                        DbCommand::RemoveProject { project_id, reply } => {
                            let _ = reply.send(db_remove_project(&conn, &project_id));
                        }
                        DbCommand::ListProjects { reply } => {
                            let _ = reply.send(db_list_projects(&conn));
                        }
                        DbCommand::SaveSession { state, reply } => {
                            let _ = reply.send(db_save_session(&mut conn, &state));
                        }
                        DbCommand::ListSessionHeaders { reply } => {
                            let _ = reply.send(db_list_session_headers(&conn));
                        }
                        DbCommand::LoadSessionState { session_id, reply } => {
                            let _ = reply.send(db_load_session_state(&conn, &session_id));
                        }
                        DbCommand::SaveAffinity { affinity, reply } => {
                            let _ = reply.send(db_save_affinity(&conn, &affinity));
                        }
                        DbCommand::LoadAffinity {
                            session_id,
                            agent_id,
                            reply,
                        } => {
                            let _ = reply.send(db_load_affinity(&conn, &session_id, &agent_id));
                        }
                        DbCommand::SearchFts {
                            query,
                            limit,
                            reply,
                        } => {
                            let _ = reply.send(db_search_fts(&conn, &query, limit));
                        }
                        DbCommand::Shutdown { reply } => {
                            let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                            drop(conn);
                            let _ = reply.send(());
                            break;
                        }
                    }
                }
            })
            .expect("spawn sqlite writer thread");
        Self { tx }
    }

    pub async fn upsert_project(&self, project: ProjectRecord) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::UpsertProject { project, reply })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    pub async fn remove_project(&self, project_id: String) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::RemoveProject { project_id, reply })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    pub async fn list_projects(&self) -> Result<Vec<ProjectRecord>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::ListProjects { reply })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    pub async fn save_session(&self, state: SessionState) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::SaveSession {
                state: Box::new(state),
                reply,
            })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    pub async fn list_session_headers(&self) -> Result<Vec<SessionHeader>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::ListSessionHeaders { reply })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    pub async fn load_session_state(&self, session_id: String) -> Result<Option<SessionState>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::LoadSessionState { session_id, reply })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    pub async fn save_affinity(&self, affinity: ProviderAffinity) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::SaveAffinity { affinity, reply })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    pub async fn load_affinity(
        &self,
        session_id: String,
        agent_id: String,
    ) -> Result<Option<ProviderAffinity>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::LoadAffinity {
                session_id,
                agent_id,
                reply,
            })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    pub async fn search_fts(&self, query: String, limit: usize) -> Result<Vec<SessionSearchHit>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(DbCommand::SearchFts {
                query,
                limit,
                reply,
            })
            .await
            .map_err(|_| AcpdError::Database("sqlite actor closed".to_string()))?;
        rx.await
            .map_err(|_| AcpdError::Database("sqlite reply dropped".to_string()))?
    }

    /// Checkpoints WAL and closes the underlying SQLite file handles synchronously.
    pub async fn shutdown(&self) {
        let (reply, rx) = oneshot::channel();
        if self.tx.send(DbCommand::Shutdown { reply }).await.is_ok() {
            let _ = rx.await;
        }
    }
}

fn init_schema(conn: &Connection, enable_wal: bool) -> Result<()> {
    let pragmas = if enable_wal {
        "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;"
    } else {
        "PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;"
    };
    conn.execute_batch(pragmas)
        .map_err(|e| AcpdError::Database(e.to_string()))?;

    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS projects (
            id TEXT PRIMARY KEY,
            root_path TEXT NOT NULL,
            display_name TEXT NOT NULL,
            project_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS sessions (
            id TEXT PRIMARY KEY,
            workspace_path TEXT NOT NULL,
            agent_id TEXT NOT NULL,
            title TEXT NOT NULL,
            header_json TEXT NOT NULL,
            state_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS transcript_entries (
            session_id TEXT NOT NULL,
            entry_id TEXT NOT NULL,
            ordinal INTEGER NOT NULL,
            text_content TEXT NOT NULL,
            entry_json TEXT NOT NULL,
            PRIMARY KEY (session_id, entry_id)
        );

        CREATE VIRTUAL TABLE IF NOT EXISTS transcript_fts USING fts5(
            session_id UNINDEXED,
            entry_id UNINDEXED,
            text_content
        );

        CREATE TABLE IF NOT EXISTS provider_affinity (
            session_id TEXT NOT NULL,
            agent_id TEXT NOT NULL,
            acp_session_id TEXT NOT NULL,
            synced_entry_count INTEGER NOT NULL,
            PRIMARY KEY (session_id, agent_id)
        );
        "#,
    )
    .map_err(|e| AcpdError::Database(e.to_string()))?;
    Ok(())
}

fn db_upsert_project(conn: &Connection, project: &ProjectRecord) -> Result<()> {
    let json = serde_json::to_string(project)?;
    let now = crate::now_rfc3339();
    conn.execute(
        "INSERT INTO projects (id, root_path, display_name, project_json, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(id) DO UPDATE SET
           root_path = excluded.root_path,
           display_name = excluded.display_name,
           project_json = excluded.project_json,
           updated_at = excluded.updated_at",
        params![
            project.id,
            project.root_path,
            project.display_name,
            json,
            now
        ],
    )
    .map_err(|e| AcpdError::Database(e.to_string()))?;
    Ok(())
}

fn db_remove_project(conn: &Connection, project_id: &str) -> Result<()> {
    conn.execute("DELETE FROM projects WHERE id = ?1", params![project_id])
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    Ok(())
}

fn db_list_projects(conn: &Connection) -> Result<Vec<ProjectRecord>> {
    let mut stmt = conn
        .prepare("SELECT project_json FROM projects ORDER BY display_name ASC")
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    let mut out = Vec::new();
    for r in rows {
        let json = r.map_err(|e| AcpdError::Database(e.to_string()))?;
        out.push(serde_json::from_str(&json)?);
    }
    Ok(out)
}

fn db_save_session(conn: &mut Connection, state: &SessionState) -> Result<()> {
    let header_json = serde_json::to_string(&state.header)?;
    let state_json = serde_json::to_string(state)?;
    let updated_at = state
        .header
        .updated_at
        .clone()
        .unwrap_or_else(crate::now_rfc3339);

    let tx = conn
        .transaction()
        .map_err(|e| AcpdError::Database(e.to_string()))?;

    tx.execute(
        "INSERT INTO sessions (id, workspace_path, agent_id, title, header_json, state_json, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(id) DO UPDATE SET
           workspace_path = excluded.workspace_path,
           agent_id = excluded.agent_id,
           title = excluded.title,
           header_json = excluded.header_json,
           state_json = excluded.state_json,
           updated_at = excluded.updated_at",
        params![
            state.header.id,
            state.header.workspace_path,
            state.header.agent_id,
            state.header.title,
            header_json,
            state_json,
            updated_at
        ],
    )
    .map_err(|e| AcpdError::Database(e.to_string()))?;

    tx.execute(
        "DELETE FROM transcript_entries WHERE session_id = ?1",
        params![state.header.id],
    )
    .map_err(|e| AcpdError::Database(e.to_string()))?;
    tx.execute(
        "DELETE FROM transcript_fts WHERE session_id = ?1",
        params![state.header.id],
    )
    .map_err(|e| AcpdError::Database(e.to_string()))?;

    for (idx, entry) in state.entries.iter().enumerate() {
        let (entry_id, searchable) = extract_searchable_entry(entry);
        let entry_json = serde_json::to_string(entry)?;
        tx.execute(
            "INSERT INTO transcript_entries (session_id, entry_id, ordinal, text_content, entry_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![state.header.id, entry_id, idx as i64, searchable, entry_json],
        )
        .map_err(|e| AcpdError::Database(e.to_string()))?;
        if !searchable.trim().is_empty() {
            tx.execute(
                "INSERT INTO transcript_fts (session_id, entry_id, text_content)
                 VALUES (?1, ?2, ?3)",
                params![state.header.id, entry_id, searchable],
            )
            .map_err(|e| AcpdError::Database(e.to_string()))?;
        }
    }

    tx.commit()
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    Ok(())
}

fn extract_searchable_entry(entry: &TranscriptEntry) -> (&str, String) {
    match entry {
        TranscriptEntry::UserPrompt { id, text, .. } => (id.as_str(), text.clone()),
        TranscriptEntry::AssistantMessage { id, text, .. } => (id.as_str(), text.clone()),
        TranscriptEntry::Thought { id, text, .. } => (id.as_str(), text.clone()),
        TranscriptEntry::LocalShell {
            id,
            command,
            stdout,
            stderr,
            ..
        } => (id.as_str(), format!("{command}\n{stdout}\n{stderr}")),
        TranscriptEntry::ProviderHandoff {
            id,
            to_agent_name,
            summary_note,
            ..
        } => (
            id.as_str(),
            format!(
                "{to_agent_name} {}",
                summary_note.as_deref().unwrap_or_default()
            ),
        ),
        TranscriptEntry::ToolCall { id, title, .. } => (id.as_str(), title.clone()),
    }
}

fn db_list_session_headers(conn: &Connection) -> Result<Vec<SessionHeader>> {
    let mut stmt = conn
        .prepare("SELECT header_json FROM sessions ORDER BY updated_at DESC")
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    let mut out = Vec::new();
    for r in rows {
        let json = r.map_err(|e| AcpdError::Database(e.to_string()))?;
        let mut header: SessionHeader = serde_json::from_str(&json)?;
        header.is_connected = false;
        header.is_cold_restored = true;
        out.push(header);
    }
    Ok(out)
}

fn db_load_session_state(conn: &Connection, session_id: &str) -> Result<Option<SessionState>> {
    let json: Option<String> = conn
        .query_row(
            "SELECT state_json FROM sessions WHERE id = ?1",
            params![session_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    match json {
        Some(raw) => Ok(Some(serde_json::from_str(&raw)?)),
        None => Ok(None),
    }
}

fn db_save_affinity(conn: &Connection, affinity: &ProviderAffinity) -> Result<()> {
    conn.execute(
        "INSERT INTO provider_affinity (session_id, agent_id, acp_session_id, synced_entry_count)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(session_id, agent_id) DO UPDATE SET
           acp_session_id = excluded.acp_session_id,
           synced_entry_count = excluded.synced_entry_count",
        params![
            affinity.session_id,
            affinity.agent_id,
            affinity.acp_session_id,
            affinity.synced_entry_count as i64
        ],
    )
    .map_err(|e| AcpdError::Database(e.to_string()))?;
    Ok(())
}

fn db_load_affinity(
    conn: &Connection,
    session_id: &str,
    agent_id: &str,
) -> Result<Option<ProviderAffinity>> {
    conn.query_row(
        "SELECT session_id, agent_id, acp_session_id, synced_entry_count
         FROM provider_affinity WHERE session_id = ?1 AND agent_id = ?2",
        params![session_id, agent_id],
        |row| {
            Ok(ProviderAffinity {
                session_id: row.get(0)?,
                agent_id: row.get(1)?,
                acp_session_id: row.get(2)?,
                synced_entry_count: row.get::<_, i64>(3)? as u64,
            })
        },
    )
    .optional()
    .map_err(|e| AcpdError::Database(e.to_string()))
}

fn db_search_fts(conn: &Connection, query: &str, limit: usize) -> Result<Vec<SessionSearchHit>> {
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut stmt = conn
        .prepare(
            "SELECT session_id, entry_id, snippet(transcript_fts, 2, '[', ']', '...', 16)
             FROM transcript_fts
             WHERE transcript_fts MATCH ?1
             LIMIT ?2",
        )
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    let rows = stmt
        .query_map(params![trimmed, limit as i64], |row| {
            Ok(SessionSearchHit {
                session_id: row.get(0)?,
                entry_id: row.get(1)?,
                snippet: row.get(2)?,
            })
        })
        .map_err(|e| AcpdError::Database(e.to_string()))?;
    let mut hits = Vec::new();
    for r in rows {
        hits.push(r.map_err(|e| AcpdError::Database(e.to_string()))?);
    }
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn persists_sessions_affinity_and_fts5_search() {
        let store = SqliteStore::in_memory().expect("in-memory sqlite");
        let mut state = SessionState::new(
            "sess-fts-1",
            Some("node-1".to_string()),
            None,
            "/repo",
            "agy",
            "WAL Test",
            "2026-12-11T00:00:00Z",
        );
        state.apply_user_prompt(
            "Implement Win32 Job Object teardown",
            "2026-12-11T00:00:01Z",
            false,
            None,
            None,
            None,
        );
        store.save_session(state.clone()).await.expect("save");

        store
            .save_affinity(ProviderAffinity {
                session_id: "sess-fts-1".to_string(),
                agent_id: "agy".to_string(),
                acp_session_id: "remote-acp-42".to_string(),
                synced_entry_count: 1,
            })
            .await
            .expect("affinity");

        let headers = store.list_session_headers().await.expect("headers");
        assert_eq!(headers.len(), 1);
        assert!(headers[0].is_cold_restored);

        let loaded = store
            .load_session_state("sess-fts-1".to_string())
            .await
            .expect("load")
            .expect("exists");
        assert_eq!(loaded.entries.len(), 1);

        let aff = store
            .load_affinity("sess-fts-1".to_string(), "agy".to_string())
            .await
            .expect("aff")
            .expect("exists");
        assert_eq!(aff.acp_session_id, "remote-acp-42");

        let hits = store
            .search_fts("Job Object".to_string(), 10)
            .await
            .expect("fts");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].session_id, "sess-fts-1");
    }
}
