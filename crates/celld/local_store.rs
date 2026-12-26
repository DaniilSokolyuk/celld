// Modified by ryuzcorp (ryuzcorp/celld): staged activation.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The persistent object store for `celld dev`.
//!
//! The development supervisor and its node are separate processes, and both
//! write the fleet store during a reload. SQLite supplies the cross-process
//! transaction that a directory of files cannot: a conditional update checks
//! its ETag and installs the new object in one commit. This backend is local to
//! one development machine. It is not a shared-filesystem production mode.

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream};
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use futures_util::TryStreamExt as _;
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::{Path, DELIMITER};
use object_store::{
    Attribute, AttributeValue, Attributes, Error, GetOptions, GetResult, GetResultPayload,
    ListResult, MultipartId, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use rusqlite::config::DbConfig;
use rusqlite::{params, Connection, OptionalExtension as _, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

const STORE: &str = "celld development store";

/// An object is one value of SQLite, which has at most 1,000,000,000 bytes with the rest of
/// its row (`SQLITE_MAX_LENGTH`).
const LONGEST: u64 = if cfg!(test) { 64 << 20 } else { 999_000_000 };

fn fits(size: u64) -> object_store::Result<()> {
    if size <= LONGEST {
        return Ok(());
    }
    Err(message_error(
        "celld dev keeps objects of at most 999 MB; the bucket of a fleet has the limits of \
         its provider",
    ))
}

#[derive(Clone, Debug)]
pub(crate) struct LocalStore {
    database: PathBuf,
    /// A connection that stays open while the store does. Each call opens the
    /// file for itself. SQLite deletes the write-ahead log with the last
    /// connection that closes, and that races an open in another process: a
    /// committed write is lost, or the file ends up malformed. The held
    /// connection takes no lock that a call waits for.
    held: Arc<Mutex<Option<Held>>>,
}

#[derive(Debug)]
struct Held {
    /// The device and the inode of the file.
    file: (u64, u64),
    _connection: Connection,
}

#[derive(Debug)]
struct StoredObject {
    key: String,
    body: Vec<u8>,
    size: u64,
    etag: i64,
    modified_ms: i64,
    attributes: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct StoredAttribute {
    kind: String,
    name: Option<String>,
    value: String,
}

impl LocalStore {
    pub(crate) fn open(database: impl AsRef<FsPath>) -> object_store::Result<Self> {
        let database = database.as_ref().to_path_buf();
        let store = Self {
            database,
            held: Arc::default(),
        };
        let connection = store.open_file()?;
        enter_wal(&connection)?;
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS objects (
                   key TEXT PRIMARY KEY,
                   body BLOB NOT NULL,
                   etag INTEGER NOT NULL,
                   modified_ms INTEGER NOT NULL,
                   attributes TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS store_sequence (
                   singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                   next_etag INTEGER NOT NULL
                 );
                 INSERT OR IGNORE INTO store_sequence(singleton, next_etag) VALUES (1, 1);
                 CREATE TABLE IF NOT EXISTS uploads (
                   id TEXT PRIMARY KEY,
                   key TEXT NOT NULL,
                   opened_ms INTEGER NOT NULL,
                   attributes TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS upload_parts (
                   upload TEXT NOT NULL,
                   number INTEGER NOT NULL,
                   etag TEXT NOT NULL,
                   body BLOB NOT NULL,
                   PRIMARY KEY (upload, number)
                 );",
            )
            .map_err(db_error)?;
        // R2 ends an upload after seven days.
        let old = crate::asyncrt::wall_ms() - 7 * 24 * 3600 * 1000;
        connection
            .execute_batch(&format!(
                "DELETE FROM uploads WHERE opened_ms < {old};
                 DELETE FROM upload_parts WHERE upload NOT IN (SELECT id FROM uploads);"
            ))
            .map_err(db_error)?;
        // `IF NOT EXISTS` would look at the table first. The tests put a broken view
        // in its place to make an outage, and a node has to start in one.
        let indexed: bool = connection
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'objects_listing')",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if !indexed {
            // What a listing needs. In the table it stands behind the body.
            connection
                .execute_batch(
                    "CREATE INDEX IF NOT EXISTS objects_listing
                       ON objects(key, etag, modified_ms, length(body));",
                )
                .map_err(db_error)?;
        }
        store.hold()?;
        Ok(store)
    }

    fn connect(&self) -> object_store::Result<Connection> {
        self.hold()?;
        self.open_file()
    }

    fn open_file(&self) -> object_store::Result<Connection> {
        let connection = Connection::open(&self.database).map_err(db_error)?;
        configure_connection(&connection)?;
        Ok(connection)
    }

    /// Hold the file that has the name now. A call always opens by name, so it
    /// sees a file that was put in the place of the old one, and this follows.
    fn hold(&self) -> object_store::Result<()> {
        let file = self.file()?;
        let mut held = self.held.lock().unwrap();
        if held.as_ref().is_some_and(|held| held.file == file) {
            return Ok(());
        }
        let connection = self.open_file()?;
        // A connection counts as open for the others after its first read.
        connection
            .query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))
            .map_err(db_error)?;
        *held = Some(Held {
            file,
            _connection: connection,
        });
        Ok(())
    }

    // Never open the file but through SQLite: closing any descriptor of it
    // drops the locks that this process has on it.
    #[allow(clippy::disallowed_methods)] // An operator-owned host path.
    fn file(&self) -> object_store::Result<(u64, u64)> {
        use std::os::unix::fs::MetadataExt as _;
        let file = std::fs::metadata(&self.database).map_err(db_error)?;
        Ok((file.dev(), file.ino()))
    }

    fn read(&self, key: &str) -> object_store::Result<StoredObject> {
        self.connect()?
            .query_row(
                "SELECT key, body, etag, modified_ms, attributes, length(body)
                 FROM objects WHERE key = ?1",
                [key],
                |row| {
                    Ok(StoredObject {
                        key: row.get(0)?,
                        body: row.get(1)?,
                        size: row.get(5)?,
                        etag: row.get(2)?,
                        modified_ms: row.get(3)?,
                        attributes: row.get(4)?,
                    })
                },
            )
            .optional()
            .map_err(db_error)?
            .ok_or_else(|| not_found(key))
    }

    /// Visit the objects whose key begins with `prefix` and comes after `after`,
    /// in the order of the keys, until `visit` returns false. Nodes list small
    /// prefixes from timers, so this reads neither a body nor another prefix
    /// (denoland/celld#328).
    fn scan(
        &self,
        prefix: &str,
        after: Option<&str>,
        mut visit: impl FnMut(ObjectMeta) -> object_store::Result<bool>,
    ) -> object_store::Result<()> {
        let connection = self.connect()?;
        // SQLite is free to take the index of the primary key and to go through
        // the bodies, so the index has a name here.
        let mut statement = connection
            .prepare(
                "SELECT key, etag, modified_ms, length(body)
                 FROM objects INDEXED BY objects_listing
                 WHERE key >= ?1 AND key IS NOT ?2 ORDER BY key",
            )
            .map_err(db_error)?;
        let start = after.unwrap_or_default().max(prefix);
        let mut rows = statement.query(params![start, after]).map_err(db_error)?;
        while let Some(row) = rows.next().map_err(db_error)? {
            let key: String = row.get(0).map_err(db_error)?;
            if !key.starts_with(prefix) {
                break;
            }
            let meta = object_meta(
                &key,
                row.get(1).map_err(db_error)?,
                row.get(2).map_err(db_error)?,
                row.get(3).map_err(db_error)?,
            )?;
            if !visit(meta)? {
                break;
            }
        }
        Ok(())
    }

    /// Run a listing off the runtime's threads: a busy store can take the whole
    /// busy timeout.
    async fn listing<T: Send + 'static>(
        &self,
        listing: impl FnOnce(&Self) -> object_store::Result<T> + Send + 'static,
    ) -> object_store::Result<T> {
        let store = self.clone();
        crate::asyncrt::blocking(move || listing(&store))
            .await
            .map_err(db_error)?
    }

    fn list_after(
        &self,
        prefix: Option<&Path>,
        after: Option<String>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let prefix = directory(prefix);
        let store = self.clone();
        let objects = async move {
            let objects = store.listing(move |store| {
                let mut objects = Vec::new();
                store.scan(&prefix, after.as_deref(), |meta| {
                    objects.push(Ok(meta));
                    Ok(true)
                })?;
                Ok(objects)
            });
            Ok::<_, Error>(stream::iter(objects.await?))
        };
        stream::once(objects).try_flatten().boxed()
    }

    fn put_sync(
        &self,
        key: String,
        body: Bytes,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        fits(body.len() as u64)?;
        let attributes = encode_attributes(&options.attributes)?;
        let modified_ms = crate::asyncrt::wall_ms();
        let mut connection = self.connect()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let current = transaction
            .query_row("SELECT etag FROM objects WHERE key = ?1", [&key], |row| {
                row.get::<_, i64>(0)
            })
            .optional()
            .map_err(db_error)?;
        match options.mode {
            PutMode::Overwrite => {}
            PutMode::Create if current.is_some() => return Err(already_exists(&key)),
            PutMode::Create => {}
            PutMode::Update(version) => {
                let current = current.map(|etag| etag.to_string());
                if current.as_deref().is_none() || version.e_tag.as_deref() != current.as_deref() {
                    return Err(precondition(&key));
                }
            }
        }
        let result = store_object(&transaction, &key, &body, modified_ms, &attributes)?;
        transaction.commit().map_err(db_error)?;
        Ok(result)
    }

    fn copy_sync(&self, from: &str, to: &str, create: bool) -> object_store::Result<()> {
        let source = self.read(from)?;
        let attributes = decode_attributes(&source.attributes)?;
        self.put_sync(
            to.to_string(),
            source.body.into(),
            PutOptions {
                mode: if create {
                    PutMode::Create
                } else {
                    PutMode::Overwrite
                },
                attributes,
                ..PutOptions::default()
            },
        )?;
        Ok(())
    }
}

/// Put an object under `key` and give it the next etag.
fn store_object(
    transaction: &rusqlite::Transaction<'_>,
    key: &str,
    body: &[u8],
    modified_ms: i64,
    attributes: &str,
) -> object_store::Result<PutResult> {
    let etag = transaction
        .query_row(
            "UPDATE store_sequence SET next_etag = next_etag + 1
             WHERE singleton = 1 RETURNING next_etag - 1",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(db_error)?;
    transaction
        .execute(
            "INSERT INTO objects(key, body, etag, modified_ms, attributes)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(key) DO UPDATE SET
               body = excluded.body,
               etag = excluded.etag,
               modified_ms = excluded.modified_ms,
               attributes = excluded.attributes",
            params![key, body, etag, modified_ms, attributes],
        )
        .map_err(db_error)?;
    Ok(PutResult {
        e_tag: Some(etag.to_string()),
        version: None,
    })
}

/// Turn the write-ahead log on. SQLite does not wait here: when two processes
/// open a new file at once, one of them gets "database is locked" at once,
/// whatever its busy timeout is.
#[allow(clippy::disallowed_methods)] // Only at the start, before any runtime work.
fn enter_wal(connection: &Connection) -> object_store::Result<()> {
    let began = std::time::Instant::now();
    loop {
        match connection.pragma_update(None, "journal_mode", "WAL") {
            Err(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && began.elapsed() < Duration::from_secs(30) =>
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            done => return done.map_err(db_error),
        }
    }
}

fn configure_connection(connection: &Connection) -> object_store::Result<()> {
    // `synchronous` is connection-local. Setting it only while the schema is
    // created leaves later writes at the bundled SQLite default, so a build
    // configuration can silently weaken the development store's durability.
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(db_error)?;
    // A connection to a file that was replaced must not delete the log of the
    // new one, which has the same name.
    connection
        .set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .map_err(db_error)?;
    connection
        .busy_timeout(Duration::from_secs(30))
        .map_err(db_error)
}

impl fmt::Display for LocalStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "LocalStore({})", self.database.display())
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let store = self.clone();
        let key = location.to_string();
        let body: Bytes = payload.into();
        crate::asyncrt::blocking(move || store.put_sync(key, body, options))
            .await
            .map_err(db_error)?
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        if let Some(slot) = options.extensions.get::<crate::r2_upload::UploadIdSlot>() {
            slot.fill(self.open_upload(location, &options.attributes).await?);
        }
        Ok(Box::new(LocalUpload {
            store: self.clone(),
            location: location.clone(),
            attributes: options.attributes,
            parts: Arc::new(Mutex::new(Vec::new())),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let store = self.clone();
        let key = location.to_string();
        let object = crate::asyncrt::blocking(move || store.read(&key))
            .await
            .map_err(db_error)??;
        let meta = object_meta(&object.key, object.etag, object.modified_ms, object.size)?;
        options.check_preconditions(&meta)?;
        let full = 0..object.body.len() as u64;
        let range = match options.range {
            Some(range) => range.as_range(full.end).map_err(db_error)?,
            None => full,
        };
        let body = Bytes::from(object.body).slice(range.start as usize..range.end as usize);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(body) }).boxed()),
            meta,
            range,
            attributes: decode_attributes(&object.attributes)?,
        })
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        let store = self.clone();
        let key = location.to_string();
        crate::asyncrt::blocking(move || {
            store
                .connect()?
                .execute("DELETE FROM objects WHERE key = ?1", [key])
                .map_err(db_error)?;
            Ok(())
        })
        .await
        .map_err(db_error)?
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_after(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_after(prefix, Some(offset.to_string()))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let options = PaginatedListOptions {
            delimiter: Some(DELIMITER.into()),
            ..PaginatedListOptions::default()
        };
        let prefix = directory(prefix);
        Ok(self.list_paginated(Some(&prefix), options).await?.result)
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let store = self.clone();
        let from = from.to_string();
        let to = to.to_string();
        crate::asyncrt::blocking(move || store.copy_sync(&from, &to, false))
            .await
            .map_err(db_error)?
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let store = self.clone();
        let from = from.to_string();
        let to = to.to_string();
        crate::asyncrt::blocking(move || store.copy_sync(&from, &to, true))
            .await
            .map_err(db_error)?
    }
}

/// Run `work` on the open upload `id` of `key`, in one transaction.
fn with_upload<T>(
    store: &LocalStore,
    key: &str,
    id: &str,
    work: impl FnOnce(&rusqlite::Transaction<'_>, String) -> object_store::Result<T>,
) -> object_store::Result<T> {
    let mut connection = store.connect()?;
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    let attributes = transaction
        .query_row(
            "SELECT attributes FROM uploads WHERE id = ?1 AND key = ?2",
            [id, key],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?
        .ok_or_else(|| not_found(key))?;
    let done = work(&transaction, attributes)?;
    transaction.commit().map_err(db_error)?;
    Ok(done)
}

fn end_upload(transaction: &rusqlite::Transaction<'_>, id: &str) -> object_store::Result<()> {
    for sql in [
        "DELETE FROM upload_parts WHERE upload = ?1",
        "DELETE FROM uploads WHERE id = ?1",
    ] {
        transaction.execute(sql, [id]).map_err(db_error)?;
    }
    Ok(())
}

impl LocalStore {
    async fn open_upload(
        &self,
        location: &Path,
        attributes: &Attributes,
    ) -> object_store::Result<MultipartId> {
        let store = self.clone();
        let key = location.to_string();
        let attributes = encode_attributes(attributes)?;
        crate::asyncrt::blocking(move || {
            let id: String = store
                .connect()?
                .query_row(
                    "INSERT INTO uploads(id, key, opened_ms, attributes)
                     VALUES (lower(hex(randomblob(16))), ?1, ?2, ?3) RETURNING id",
                    params![key, crate::asyncrt::wall_ms(), attributes],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            Ok(id)
        })
        .await
        .map_err(db_error)?
    }
}

/// Uploads that any process on the file can go on with.
#[async_trait]
impl MultipartStore for LocalStore {
    async fn create_multipart(&self, path: &Path) -> object_store::Result<MultipartId> {
        self.open_upload(path, &Attributes::default()).await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> object_store::Result<PartId> {
        let (store, key, id) = (self.clone(), path.to_string(), id.clone());
        let body: Bytes = data.into();
        crate::asyncrt::blocking(move || {
            use md5::Digest as _;
            let etag = format!("\"{:x}\"", md5::Md5::digest(&body));
            with_upload(&store, &key, &id, |transaction, _| {
                // The part that this one replaces does not count.
                let others: u64 = transaction
                    .query_row(
                        "SELECT coalesce(sum(length(body)), 0) FROM upload_parts
                         WHERE upload = ?1 AND number <> ?2",
                        params![id, part_idx as i64 + 1],
                        |row| row.get(0),
                    )
                    .map_err(db_error)?;
                fits(others + body.len() as u64)?;
                transaction
                    .execute(
                        "INSERT OR REPLACE INTO upload_parts(upload, number, etag, body)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![id, part_idx as i64 + 1, etag, body.as_ref()],
                    )
                    .map_err(db_error)?;
                Ok(())
            })?;
            Ok(PartId { content_id: etag })
        })
        .await
        .map_err(db_error)?
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> object_store::Result<PutResult> {
        let (store, key, id) = (self.clone(), path.to_string(), id.clone());
        crate::asyncrt::blocking(move || {
            with_upload(&store, &key, &id, |transaction, attributes| {
                let mut body = Vec::new();
                for (number, part) in (1_i64..).zip(parts) {
                    let bytes: Option<Vec<u8>> = transaction
                        .query_row(
                            "SELECT body FROM upload_parts
                             WHERE upload = ?1 AND number = ?2 AND etag = ?3",
                            params![id, number, part.content_id],
                            |row| row.get(0),
                        )
                        .optional()
                        .map_err(db_error)?;
                    let bytes = bytes.ok_or_else(|| message_error("<Code>InvalidPart</Code>"))?;
                    body.extend_from_slice(&bytes);
                }
                end_upload(transaction, &id)?;
                let now = crate::asyncrt::wall_ms();
                store_object(transaction, &key, &body, now, &attributes)
            })
        })
        .await
        .map_err(db_error)?
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> object_store::Result<()> {
        let (store, key, id) = (self.clone(), path.to_string(), id.clone());
        crate::asyncrt::blocking(move || {
            with_upload(&store, &key, &id, |transaction, _| {
                end_upload(transaction, &id)
            })
        })
        .await
        .map_err(db_error)?
    }
}

#[async_trait]
impl PaginatedListStore for LocalStore {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        let prefix = prefix.unwrap_or_default().to_string();
        let limit = options.max_keys.unwrap_or(usize::MAX);
        let listing = self.listing(move |store| {
            let after = options.page_token.as_deref().or(options.offset.as_deref());
            let delimiter = options.delimiter.as_deref();
            let mut entries: Vec<(String, Option<Path>, Option<ObjectMeta>)> = Vec::new();
            store.scan(&prefix, after, |object| {
                let key = object.location.to_string();
                let remainder = &key[prefix.len()..];
                let common = delimiter.and_then(|delimiter| {
                    remainder.find(delimiter).map(|index| {
                        stored_location(&format!("{prefix}{}{}", &remainder[..index], delimiter))
                    })
                });
                let common = common.transpose()?;
                if let Some(common) = common {
                    if let Some((last, Some(previous), _)) = entries.last_mut() {
                        if *previous == common {
                            *last = key;
                            return Ok(true);
                        }
                    }
                    entries.push((key, Some(common), None));
                } else {
                    entries.push((key, None, Some(object)));
                }
                // The first entry of the next page says that there is one.
                Ok(entries.len() <= limit)
            })?;
            Ok(entries)
        });
        let mut entries = listing.await?;
        let truncated = entries.len() > limit;
        entries.truncate(limit);
        let page_token = truncated
            .then(|| entries.last().map(|(last, _, _)| last.clone()))
            .flatten();
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
        };
        for (_, common, object) in entries {
            if let Some(common) = common {
                result.common_prefixes.push(common);
            }
            if let Some(object) = object {
                result.objects.push(object);
            }
        }
        Ok(PaginatedListResult { result, page_token })
    }
}

#[derive(Debug)]
struct LocalUpload {
    store: LocalStore,
    location: Path,
    attributes: Attributes,
    parts: Arc<Mutex<Vec<Bytes>>>,
}

#[async_trait]
impl MultipartUpload for LocalUpload {
    fn put_part(&mut self, data: PutPayload) -> BoxFuture<'static, object_store::Result<()>> {
        let mut parts = self.parts.lock().unwrap();
        let held: usize = parts.iter().map(Bytes::len).sum();
        let fits = fits((held + data.content_length()) as u64);
        if fits.is_ok() {
            parts.push(data.into());
        }
        async { fits }.boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let parts = std::mem::take(&mut *self.parts.lock().unwrap());
        let bytes = parts.iter().map(Bytes::len).sum();
        let mut body = Vec::with_capacity(bytes);
        for part in parts {
            body.extend_from_slice(&part);
        }
        self.store
            .put_opts(
                &self.location,
                body.into(),
                PutOptions {
                    attributes: self.attributes.clone(),
                    ..PutOptions::default()
                },
            )
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.parts.lock().unwrap().clear();
        Ok(())
    }
}

fn object_meta(
    key: &str,
    etag: i64,
    modified_ms: i64,
    size: u64,
) -> object_store::Result<ObjectMeta> {
    let modified = SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_millis(modified_ms.max(0) as u64))
        .ok_or_else(|| message_error("the object timestamp is outside the system clock range"))?;
    Ok(ObjectMeta {
        location: stored_location(key)?,
        last_modified: modified.into(),
        size,
        e_tag: Some(etag.to_string()),
        version: None,
    })
}

/// What the keys below the directory `prefix` begin with. The client of every
/// fleet backend lists so: it adds a slash to the prefix, so part of a name finds
/// nothing, and neither does the prefix find an object at itself. A listing that
/// found more here hid a lookup that never found anything on S3.
fn directory(prefix: Option<&Path>) -> String {
    match prefix {
        Some(prefix) if !prefix.as_ref().is_empty() => format!("{prefix}{DELIMITER}"),
        _ => String::new(),
    }
}

fn encode_attributes(attributes: &Attributes) -> object_store::Result<String> {
    let mut stored = Vec::with_capacity(attributes.len());
    for (attribute, value) in attributes {
        let (kind, name) = match attribute {
            Attribute::ContentDisposition => ("content-disposition", None),
            Attribute::ContentEncoding => ("content-encoding", None),
            Attribute::ContentLanguage => ("content-language", None),
            Attribute::ContentType => ("content-type", None),
            Attribute::CacheControl => ("cache-control", None),
            Attribute::StorageClass => ("storage-class", None),
            Attribute::Metadata(name) => ("metadata", Some(name.as_ref().to_string())),
            _ => {
                return Err(message_error(
                    "the development store does not support this attribute",
                ))
            }
        };
        stored.push(StoredAttribute {
            kind: kind.to_string(),
            name,
            value: value.as_ref().to_string(),
        });
    }
    serde_json::to_string(&stored).map_err(db_error)
}

fn decode_attributes(encoded: &str) -> object_store::Result<Attributes> {
    let stored: Vec<StoredAttribute> = serde_json::from_str(encoded).map_err(db_error)?;
    let mut attributes = Attributes::with_capacity(stored.len());
    for stored in stored {
        let attribute = match stored.kind.as_str() {
            "content-disposition" => Attribute::ContentDisposition,
            "content-encoding" => Attribute::ContentEncoding,
            "content-language" => Attribute::ContentLanguage,
            "content-type" => Attribute::ContentType,
            "cache-control" => Attribute::CacheControl,
            "storage-class" => Attribute::StorageClass,
            "metadata" => Attribute::Metadata(stored.name.unwrap_or_default().into()),
            kind => return Err(message_error(format!("unknown stored attribute {kind:?}"))),
        };
        attributes.insert(attribute, AttributeValue::from(stored.value));
    }
    Ok(attributes)
}

#[cfg(all(test, celld_internal_tests))]
mod internal_tests {
    include!(env!("CELLD_INTERNAL_LOCAL_STORE_TESTS"));
}

/// The [`Path`] a stored key came from. Every key is stored as
/// `location.to_string()`, which is already percent-encoded, so this parses
/// that form back. `Path::from` would encode it a second time, and a listed
/// `přehled.html` would come back as `p%25C5%2599ehled.html`, a key that
/// names no object (denoland/celld#232).
fn stored_location(key: &str) -> object_store::Result<Path> {
    Ok(Path::parse(key)?)
}

fn db_error(error: impl fmt::Display) -> Error {
    message_error(error.to_string())
}

fn message_error(message: impl Into<String>) -> Error {
    Error::Generic {
        store: STORE,
        source: Box::new(std::io::Error::other(message.into())),
    }
}

fn not_found(path: &str) -> Error {
    Error::NotFound {
        path: path.to_string(),
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "the object does not exist",
        )),
    }
}

fn already_exists(path: &str) -> Error {
    Error::AlreadyExists {
        path: path.to_string(),
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "the object already exists",
        )),
    }
}

fn precondition(path: &str) -> Error {
    Error::Precondition {
        path: path.to_string(),
        source: Box::new(std::io::Error::other("the ETag does not match")),
    }
}

#[cfg(all(test, not(celld_internal_tests)))]
mod limit_tests {
    use super::*;

    /// The part that goes over the limit is refused, in words, and not the completion that
    /// comes after all of them. The upload goes on with a smaller one.
    #[test]
    fn the_part_that_is_too_much_says_so() {
        crate::asyncrt::unit_test_runtime().block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let store = LocalStore::open(directory.path().join("objects.sqlite3")).unwrap();
            let path = Path::from("large");
            let part = |mib: usize| PutPayload::from(vec![7_u8; mib << 20]);
            let refused = |error: object_store::Error| {
                let error = format!("{:#}", anyhow::Error::from(error));
                assert!(error.contains("at most 999 MB"), "{error}");
            };
            let id = store.create_multipart(&path).await.unwrap();
            let first = store.put_part(&path, &id, 0, part(40)).await.unwrap();
            refused(store.put_part(&path, &id, 1, part(40)).await.unwrap_err());
            // One in place of another is not a second one.
            store.put_part(&path, &id, 0, part(40)).await.unwrap();
            let last = store.put_part(&path, &id, 1, part(20)).await.unwrap();
            let done = store
                .complete_multipart(&path, &id, vec![first, last])
                .await;
            done.unwrap();
            assert_eq!(store.head(&path).await.unwrap().size, 60 << 20);

            let mut stream = store.put_multipart(&path).await.unwrap();
            stream.put_part(part(40)).await.unwrap();
            refused(stream.put_part(part(40)).await.unwrap_err());
            refused(store.put(&path, part(65)).await.unwrap_err());
        });
    }
}
