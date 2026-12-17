//! One in-process dispatcher shared by Unix control and HTTP.
use crate::settings::Settings;
use crate::{
    bep46::{Coordinator, PublishParams},
    catalog::{
        Catalog, Checkpoint, Intent, Publication, Retention, Row, Subscription, UnsubscribeError,
    },
    encoding,
    supervisor::Supervisor,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use spill::engine::selection::FileSelection;
use std::{io, net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::Mutex,
};

mod metainfo_base64 {
    use base64::{Engine, prelude::BASE64_STANDARD};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(
        bytes: &Option<Vec<u8>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        bytes
            .as_ref()
            .map(|bytes| BASE64_STANDARD.encode(bytes))
            .serialize(serializer)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|text| {
                BASE64_STANDARD
                    .decode(text)
                    .map_err(serde::de::Error::custom)
            })
            .transpose()
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Add {
        #[serde(default, with = "metainfo_base64")]
        metainfo: Option<Vec<u8>>,
        magnet: Option<String>,
        url: Option<String>,
        output_dir: Option<PathBuf>,
        #[serde(default)]
        remote: bool,
        #[serde(default)]
        adopt_partial: bool,
        #[serde(default)]
        paused: bool,
        #[serde(default)]
        settings: Map<String, Value>,
    },
    Pause {
        id: String,
    },
    Resume {
        id: String,
    },
    Remove {
        id: String,
        #[serde(default)]
        delete_payload: bool,
    },
    Recheck {
        id: String,
    },
    Reannounce {
        id: String,
    },
    AddPeers {
        id: String,
        peers: Vec<SocketAddr>,
    },
    Get {
        id: String,
    },
    Set {
        id: String,
        values: Map<String, Value>,
    },
    List {
        #[serde(default)]
        summary: bool,
    },
    Status {
        #[serde(default)]
        summary: bool,
    },
    Files {
        id: String,
    },
    Export {
        id: String,
    },
    Health,
    SetBandwidth {
        download_limit: Option<u64>,
        upload_limit: Option<u64>,
    },
    ExportCatalog {
        path: PathBuf,
    },
    Subscribe {
        uri: String,
        output_dir: Option<PathBuf>,
        #[serde(default)]
        remote: bool,
        #[serde(default)]
        retention: Option<Retention>,
        #[serde(default)]
        poll_interval_secs: Option<u64>,
        #[serde(default)]
        paused: bool,
        #[serde(default)]
        settings: Map<String, Value>,
    },
    Subscriptions,
    PauseSubscription {
        id: String,
    },
    ResumeSubscription {
        id: String,
    },
    RefreshSubscription {
        id: String,
    },
    Unsubscribe {
        id: String,
        #[serde(default)]
        remove_torrent: bool,
        #[serde(default)]
        delete_payload: bool,
    },
    Publish {
        torrent_id: String,
        #[serde(default)]
        update: Option<String>,
        #[serde(default)]
        salt: Option<String>,
        #[serde(default)]
        name: Option<String>,
        #[serde(default)]
        key_file: Option<PathBuf>,
        #[serde(default)]
        seq: Option<i64>,
        #[serde(default)]
        republish_interval_secs: Option<u64>,
    },
    Publications,
    Unpublish {
        id: String,
        #[serde(default)]
        delete_key: bool,
    },
    Logs,
    Shutdown,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Response {
    pub code: u8,
    pub data: Value,
    pub error: Option<String>,
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("torrent not found: {0}")]
    Missing(String),
    #[error("subscription not found: {0}")]
    MissingSubscription(String),
    #[error("publication not found: {0}")]
    MissingPublication(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Unavailable(String),
    #[error(transparent)]
    Catalog(#[from] crate::catalog::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}
impl Response {
    pub(crate) fn from_result(result: Result<Value, Error>) -> Self {
        match result {
            Ok(data) => Self {
                code: 0,
                data,
                error: None,
            },
            Err(e) => Self {
                code: match e {
                    Error::Missing(_)
                    | Error::MissingSubscription(_)
                    | Error::MissingPublication(_) => 3,
                    Error::Unavailable(_) => 4,
                    Error::Invalid(_)
                    | Error::Json(_)
                    | Error::Catalog(crate::catalog::Error::Duplicate) => 2,
                    Error::Io(ref error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::InvalidInput | io::ErrorKind::InvalidData
                        ) =>
                    {
                        2
                    }
                    _ => 1,
                },
                data: Value::Null,
                error: Some(e.to_string()),
            },
        }
    }
}
#[derive(Clone)]
pub struct Control {
    pub supervisor: Arc<Mutex<Supervisor>>,
    pub bep46: Coordinator,
}
impl Control {
    pub fn new(supervisor: Arc<Mutex<Supervisor>>, bep46: Coordinator) -> Self {
        Self { supervisor, bep46 }
    }
}
fn find_feed<T>(
    kind: &str,
    items: Vec<T>,
    id: &str,
    keys: impl Fn(&T) -> (&str, &str),
    missing: fn(String) -> Error,
) -> Result<T, Error> {
    let query = id.to_ascii_lowercase();
    if query.is_empty() {
        return Err(Error::Invalid(format!("empty {kind} ID")));
    }
    if let Some(pos) = items.iter().position(|item| keys(item).0 == query) {
        return Ok(items.into_iter().nth(pos).unwrap());
    }
    let exact_pubkey: Vec<_> = items
        .iter()
        .enumerate()
        .filter(|(_, item)| keys(item).1 == query)
        .map(|(i, _)| i)
        .collect();
    match exact_pubkey.len() {
        1 => return Ok(items.into_iter().nth(exact_pubkey[0]).unwrap()),
        count if count > 1 => {
            return Err(Error::Invalid(format!(
                "ambiguous {kind} ID '{query}' (multiple salted feeds share this public key; specify the DHT target)"
            )));
        }
        _ => {}
    }
    let matches: Vec<_> = items
        .into_iter()
        .filter(|item| {
            let (target, pubkey) = keys(item);
            target.starts_with(&query) || pubkey.starts_with(&query)
        })
        .collect();
    match matches.len() {
        0 => Err(missing(query)),
        1 => Ok(matches.into_iter().next().unwrap()),
        count => {
            let preview: Vec<_> = matches
                .iter()
                .take(5)
                .map(|item| {
                    let target = keys(item).0;
                    &target[..target.len().min(12)]
                })
                .collect();
            let suffix = if count > 5 {
                format!(", … ({count} total)")
            } else {
                String::new()
            };
            Err(Error::Invalid(format!(
                "ambiguous {kind} ID '{query}' (matches {}{suffix})",
                preview.join(", ")
            )))
        }
    }
}
fn find_subscription(db: &Catalog, id: &str) -> Result<Subscription, Error> {
    find_feed(
        "subscription",
        db.subscriptions()?,
        id,
        |s| (&s.target, &s.pubkey),
        Error::MissingSubscription,
    )
}
pub(crate) fn find_publication(db: &Catalog, id: &str) -> Result<Publication, Error> {
    find_feed(
        "publication",
        db.publications()?,
        id,
        |p| (&p.target, &p.pubkey),
        Error::MissingPublication,
    )
}
fn publication_view(p: &Publication) -> Value {
    let salt_hex = (!p.salt.is_empty()).then(|| encoding::hex_bytes(&p.salt));
    let mut uri = format!("magnet:?xs=urn:btpk:{}", p.pubkey);
    if let Some(ref salt) = salt_hex {
        uri.push_str("&s=");
        uri.push_str(salt);
    }
    json!({
        "target": p.target,
        "public_key": p.pubkey,
        "salt": salt_hex,
        "uri": uri,
        "torrent_id": p.torrent_id,
        "info_hash": p.info_hash,
        "name": p.name,
        "seq": p.seq,
        "cas_seq": p.cas_seq,
        "state": p.state,
        "republish_interval_secs": p.republish_interval_secs,
        "created_at": p.created_at,
        "last_published_at": p.last_published_at,
        "last_stored_nodes": p.last_stored_nodes,
        "last_cas_conflicts": p.last_cas_conflicts,
        "last_seq_conflicts": p.last_seq_conflicts,
        "last_error": p.last_error,
    })
}
fn subscription_view(sub: &Subscription) -> Value {
    json!({
        "target": sub.target,
        "public_key": sub.pubkey,
        "salt": (!sub.salt.is_empty()).then(|| encoding::hex_bytes(&sub.salt)),
        "uri": sub.uri,
        "name": sub.name,
        "output_dir": (!sub.remote).then_some(&sub.output_dir),
        "remote": sub.remote,
        "retention": sub.retention,
        "poll_interval_secs": sub.poll_interval_secs,
        "paused": sub.paused,
        "settings": sub.settings,
        "seq": sub.seq,
        "current_torrent_id": sub.current_torrent_id,
        "current_torrent_owned": sub.current_torrent_owned,
        "added_at": sub.added_at,
        "last_checked_at": sub.last_checked_at,
        "last_updated_at": sub.last_updated_at,
        "last_reannounced_at": sub.last_reannounced_at,
        "last_error": sub.last_error,
    })
}
pub(crate) fn find(db: &Catalog, id: &str) -> Result<Arc<Row>, Error> {
    let id = id.to_ascii_lowercase();
    if id.is_empty() {
        return Err(Error::Invalid("empty ID".into()));
    }
    if let Some(row) = db.row(&id)? {
        return Ok(row);
    }
    let rows: Vec<_> = db
        .rows()?
        .into_iter()
        .filter(|r| r.hashes().any(|hash| hash.starts_with(&id)))
        .collect();
    match rows.len() {
        0 => Err(Error::Missing(id)),
        1 => Ok(rows.into_iter().next().unwrap()),
        count => {
            let matches: Vec<_> = rows
                .iter()
                .take(5)
                .map(|r| &r.id[..r.id.len().min(12)])
                .collect();
            let suffix = if count > 5 {
                format!(", … ({count} total)")
            } else {
                String::new()
            };
            Err(Error::Invalid(format!(
                "ambiguous ID '{id}' (matches {}{suffix})",
                matches.join(", ")
            )))
        }
    }
}
impl Control {
    pub async fn handle(&self, request: Request) -> Response {
        Response::from_result(self.dispatch(request).await)
    }
    async fn dispatch(&self, mut request: Request) -> Result<Value, Error> {
        let mut from_url = false;
        if let Request::Add {
            metainfo,
            magnet,
            url,
            output_dir,
            remote,
            adopt_partial,
            ..
        } = &mut request
        {
            if usize::from(metainfo.is_some())
                + usize::from(magnet.is_some())
                + usize::from(url.is_some())
                != 1
            {
                return Err(Error::Invalid(
                    "provide exactly one of metainfo, magnet, or url".into(),
                ));
            }
            if *remote && output_dir.is_some() {
                return Err(Error::Invalid(
                    "remote storage cannot use output_dir".into(),
                ));
            }
            if *remote && *adopt_partial {
                return Err(Error::Invalid(
                    "remote storage cannot use adopt_partial".into(),
                ));
            }
            if output_dir.as_ref().is_some_and(|path| !path.is_absolute()) {
                return Err(Error::Invalid("output_dir must be absolute".into()));
            }
            if let Some(source) = url.take() {
                from_url = true;
                let (mut shutdown, allow_local_network) = {
                    let supervisor = self.supervisor.lock().await;
                    (
                        supervisor.shutdown.subscribe(),
                        supervisor.config.allow_local_network,
                    )
                };
                if *shutdown.borrow() {
                    return Err(Error::Unavailable("daemon is shutting down".into()));
                }
                // Network I/O must not hold up other control requests.
                *metainfo = Some(tokio::select! {
                    result = crate::metainfo_url::fetch(&source, allow_local_network) => result?,
                    _ = shutdown.changed() => return Err(Error::Unavailable("daemon is shutting down".into())),
                });
            }
        }
        // BEP 46 refresh and unsubscribe acquire per-target locks outside Supervisor lock.
        if let Request::RefreshSubscription { id } = &request {
            let target = {
                let supervisor = self.supervisor.lock().await;
                if *supervisor.shutdown.borrow() {
                    return Err(Error::Unavailable("daemon is shutting down".into()));
                }
                find_subscription(&supervisor.db, id)?.target
            };
            let updated = self.bep46.refresh_subscription(&target).await?;
            return Ok(subscription_view(&updated));
        }
        if let Request::Unsubscribe {
            id,
            remove_torrent,
            delete_payload,
        } = &request
        {
            let target = {
                let supervisor = self.supervisor.lock().await;
                if *supervisor.shutdown.borrow() {
                    return Err(Error::Unavailable("daemon is shutting down".into()));
                }
                find_subscription(&supervisor.db, id)?.target
            };
            let lock = self.bep46.target_lock(&target);
            let _guard = lock.lock().await;
            if let Request::Publish {
                torrent_id,
                update,
                salt,
                name,
                key_file,
                seq,
                republish_interval_secs,
            } = request
            {
                let published = self
                    .bep46
                    .publish(PublishParams {
                        torrent_id,
                        update,
                        salt,
                        name,
                        key_file,
                        seq,
                        republish_interval_secs,
                    })
                    .await?;
                return Ok(publication_view(&published));
            }
            if let Request::Unpublish { id, delete_key } = request {
                let removed = self.bep46.unpublish(&id, delete_key).await?;
                return Ok(json!({
                    "unpublished": removed.target,
                    "public_key": removed.pubkey,
                    "salt": (!removed.salt.is_empty()).then(|| encoding::hex_bytes(&removed.salt)),
                    "deleted_key": delete_key,
                }));
            }
            let mut supervisor = self.supervisor.lock().await;
            if *supervisor.shutdown.borrow() {
                return Err(Error::Unavailable("daemon is shutting down".into()));
            }
            let (sub, action) = supervisor
                .db
                .delete_subscription(&target, *remove_torrent, *delete_payload)
                .map_err(|err| match err {
                    UnsubscribeError::Missing => Error::MissingSubscription(id.clone()),
                    UnsubscribeError::NotOwned => {
                        Error::Invalid("subscription does not own its current torrent".into())
                    }
                    UnsubscribeError::Shared => Error::Invalid(
                        "current torrent is still referenced by another subscription".into(),
                    ),
                    UnsubscribeError::RemoteDelete => {
                        Error::Invalid("remote payload deletion is not supported".into())
                    }
                    UnsubscribeError::Catalog(e) => Error::Catalog(e),
                })?;
            self.bep46.cancel_pending_poll(&target);
            let (removed_torrent, deleted_payload) = if let Some((torrent_id, intent)) = action {
                if intent == Intent::RemoveDelete && !sub.remote {
                    supervisor.register_version_dir_cleanup(
                        torrent_id.clone(),
                        sub.output_dir.join(&sub.target[..16]),
                    );
                }
                let deleted = supervisor
                    .remove(&torrent_id, intent == Intent::RemoveDelete)
                    .await?;
                supervisor.reconcile().await?;
                (Some(torrent_id), deleted)
            } else {
                (None, false)
            };
            return Ok(json!({
                "unsubscribed": sub.target,
                "public_key": sub.pubkey,
                "salt": (!sub.salt.is_empty()).then(|| encoding::hex_bytes(&sub.salt)),
                "removed_torrent": removed_torrent,
                "deleted_payload": deleted_payload,
            }));
        }
        if let Request::Publish {
            torrent_id,
            update,
            salt,
            name,
            key_file,
            seq,
            republish_interval_secs,
        } = request
        {
            let published = self
                .bep46
                .publish(PublishParams {
                    torrent_id,
                    update,
                    salt,
                    name,
                    key_file,
                    seq,
                    republish_interval_secs,
                })
                .await?;
            return Ok(publication_view(&published));
        }
        if let Request::Unpublish { id, delete_key } = request {
            let removed = self.bep46.unpublish(&id, delete_key).await?;
            return Ok(json!({
                "unpublished": removed.target,
                "public_key": removed.pubkey,
                "salt": (!removed.salt.is_empty()).then(|| encoding::hex_bytes(&removed.salt)),
                "deleted_key": delete_key,
            }));
        }
        let mut supervisor = self.supervisor.lock().await;
        if *supervisor.shutdown.borrow()
            && !matches!(request, Request::Health | Request::Status { .. })
        {
            return Err(Error::Unavailable("daemon is shutting down".into()));
        }
        match request {
            Request::Health => Ok(supervisor.health().await),
            Request::Logs => {
                let (enabled, path) = (
                    supervisor.config.logging.file_enabled,
                    supervisor.config.state_dir.join("debug.log"),
                );
                drop(supervisor);
                let (text, truncated) = crate::logging::read_tail(enabled, &path).await?;
                Ok(json!({"enabled": enabled, "text": text, "truncated": truncated}))
            }
            Request::ExportCatalog { path } => {
                let source = supervisor.config.state_dir.join("catalog.sqlite");
                drop(supervisor);
                let target = path.clone();
                tokio::task::spawn_blocking(move || crate::catalog::export(&source, &target))
                    .await
                    .map_err(io::Error::other)??;
                Ok(json!({"path": path}))
            }
            Request::SetBandwidth {
                download_limit,
                upload_limit,
            } => {
                if download_limit.is_none() && upload_limit.is_none() {
                    return Err(Error::Invalid("specify a download or upload cap".into()));
                }
                Ok(supervisor.set_bandwidth(download_limit, upload_limit))
            }
            Request::Shutdown => {
                supervisor.shutdown.send_replace(true);
                Ok(json!({"stopping":true}))
            }
            Request::List { summary } | Request::Status { summary } => {
                let rows = supervisor.db.rows()?;
                Ok(
                    json!({"health":supervisor.health().await,"torrents":rows.iter().map(|r|supervisor.view(r, summary)).collect::<Vec<_>>()}),
                )
            }
            Request::Add {
                metainfo,
                magnet,
                url: _,
                output_dir,
                remote,
                adopt_partial,
                paused,
                settings,
            } => {
                let output_dir =
                    output_dir.unwrap_or_else(|| supervisor.config.download_dir.clone());
                let mut settings = patch_settings(&supervisor.config.defaults, settings)?;
                let added_at = crate::catalog::now();
                let mut parsed = None;
                let mut parsed_magnet = None;
                let identity = match (&metainfo, &magnet) {
                    (Some(bytes), None) if bytes.len() <= spill::engine::profile::MAX_META => {
                        let meta = spill::engine::parse_owned(bytes).map_err(|error| {
                            if from_url {
                                Error::Invalid(format!(
                                    "fetched URL is not valid .torrent metainfo: {error}"
                                ))
                            } else {
                                Error::from(io::Error::from(error))
                            }
                        })?;
                        if meta.is_private() {
                            settings.dht = false;
                            settings.pex = false;
                            settings.announce_all_tiers = false;
                        }
                        let identity = meta.info_hash();
                        parsed = Some(Arc::new(meta));
                        identity
                    }
                    (None, Some(uri)) => {
                        let magnet =
                            match spill::protocol::magnet::Magnet::parse(uri, Default::default()) {
                                Ok(magnet) => magnet,
                                Err(spill::protocol::magnet::Error::MissingHash)
                                    if spill::protocol::magnet::MutableMagnet::parse(
                                        uri,
                                        Default::default(),
                                    )
                                    .is_ok() =>
                                {
                                    return Err(Error::Invalid(
                                        "mutable magnet links require 'spill subscribe'".into(),
                                    ));
                                }
                                Err(e) => return Err(Error::Invalid(e.to_string())),
                            };
                        let identity = magnet.info_hash();
                        parsed_magnet = Some(magnet);
                        identity
                    }
                    (Some(_), None) => {
                        return Err(Error::Invalid("metainfo exceeds 16 MiB".into()));
                    }
                    _ => unreachable!("add source validated before dispatch"),
                };
                let id = identity.to_string();
                let mut row = Row {
                    id: id.clone(),
                    identity,
                    parsed,
                    magnet,
                    output_dir,
                    remote,
                    adopt_partial,
                    intent: if paused { Intent::Paused } else { Intent::Run },
                    settings,
                    checkpoint: Checkpoint::default(),
                    progress: crate::catalog::ProgressSummary::default(),
                    created_files: None,
                    last_error: None,
                    retry_count: 0,
                    retry_at: 0,
                    added_at,
                };
                let mut duplicate: Option<Arc<Row>> = None;
                for hash in row.hashes() {
                    if let Some(existing) = supervisor.db.row(&hash)? {
                        if duplicate.as_ref().is_some_and(|old| old.id != existing.id) {
                            return Err(crate::catalog::Error::Duplicate.into());
                        }
                        duplicate = Some(existing);
                    }
                }
                if let Some(existing) = duplicate {
                    let Some(magnet) = parsed_magnet.filter(|m| m.select_only().is_some()) else {
                        return Err(crate::catalog::Error::Duplicate.into());
                    };
                    if identity
                        .v1()
                        .is_some_and(|hash| existing.identity.v1() != Some(hash))
                        || identity
                            .v2()
                            .is_some_and(|hash| existing.identity.v2() != Some(hash))
                    {
                        return Err(crate::catalog::Error::Duplicate.into());
                    }
                    if let Some((settings, uri)) = magnet_selection(&existing, &magnet)? {
                        if existing.parsed.is_some()
                            && (!supervisor.is_running(&existing.id)
                                || supervisor.is_running_transfer(&existing.id))
                        {
                            supervisor
                                .db
                                .selection(&existing.id, &settings, uri.as_deref())?;
                            if !supervisor.set_torrent_file_priorities(
                                &existing.id,
                                &settings.file_priorities,
                            )? {
                                supervisor.reconcile().await?;
                            }
                        } else {
                            supervisor.stop(&existing.id).await?;
                            // Resolution may have published metadata while stop was joining.
                            let current =
                                supervisor.db.row(&existing.id)?.expect("existing torrent");
                            let updated =
                                magnet_selection(&current, &magnet).and_then(|selection| {
                                    if let Some((settings, uri)) = selection {
                                        supervisor.db.selection(
                                            &existing.id,
                                            &settings,
                                            uri.as_deref(),
                                        )?;
                                    }
                                    Ok(())
                                });
                            supervisor.reconcile().await?;
                            updated?;
                        }
                    }
                    return Ok(json!({"id":existing.id}));
                }
                validate_settings(&row, &row.settings)?;
                row.refresh_progress(None);
                if remote {
                    let destination = supervisor.remote_destination(&row)?;
                    if let (spill::engine::torrent::Destination::Remote(destination), Some(meta)) =
                        (&destination, &row.parsed)
                    {
                        destination.validate(meta)?;
                    }
                    drop(destination);
                } else {
                    std::fs::create_dir_all(&row.output_dir)?;
                }
                supervisor.db.insert(&row)?;
                supervisor.reconcile().await?;
                Ok(json!({"id":id}))
            }
            Request::Reannounce { id } => {
                let row = find(&supervisor.db, &id)?;
                if !row.settings.trackers {
                    return Err(Error::Invalid("trackers are disabled".into()));
                }
                supervisor.reannounce(row.identity).await?;
                Ok(json!({}))
            }
            Request::AddPeers { id, peers } => {
                let row = find(&supervisor.db, &id)?;
                if peers.is_empty() {
                    return Err(Error::Invalid("specify at least one peer address".into()));
                }
                if row.parsed.as_ref().is_some_and(|meta| meta.is_private()) {
                    return Err(Error::Invalid(
                        "direct peers are disabled for private torrents".into(),
                    ));
                }
                supervisor.add_peers(&row.id, &peers)?;
                Ok(json!({"id": row.id, "queued": peers.len()}))
            }
            Request::Get { id } => {
                let row = find(&supervisor.db, &id)?;
                Ok(supervisor.view(&row, false))
            }
            Request::Set { id, values } => {
                let row = find(&supervisor.db, &id)?;
                let settings = patch_row_settings(&row, values.clone())?;
                validate_settings(&row, &settings)?;
                let live_only = Settings {
                    download_limit: settings.download_limit,
                    upload_limit: settings.upload_limit,
                    file_priorities: settings.file_priorities.clone(),
                    tracker_tiers: settings.tracker_tiers.clone(),
                    ..row.settings.clone()
                } == settings;
                let priorities_changed = row.settings.file_priorities != settings.file_priorities;
                let trackers_changed = row.settings.tracker_tiers != settings.tracker_tiers;
                let settings = if live_only && !priorities_changed && !trackers_changed {
                    let settings = supervisor.db.set_bandwidth(
                        &row.id,
                        settings.download_limit,
                        settings.upload_limit,
                    )?;
                    supervisor.set_torrent_bandwidth(
                        &row.id,
                        settings.download_limit,
                        settings.upload_limit,
                    );
                    settings
                } else if live_only
                    && row.parsed.is_some()
                    && (!supervisor.is_running(&row.id) || supervisor.is_running_transfer(&row.id))
                {
                    supervisor.db.settings(&row.id, &settings)?;
                    supervisor.set_torrent_bandwidth(
                        &row.id,
                        settings.download_limit,
                        settings.upload_limit,
                    );
                    let mut live_applied = true;
                    if priorities_changed {
                        live_applied &= supervisor
                            .set_torrent_file_priorities(&row.id, &settings.file_priorities)?;
                    }
                    if trackers_changed {
                        live_applied &= supervisor
                            .set_torrent_tracker_tiers(&row.id, settings.tracker_tiers.clone())?;
                    }
                    if !live_applied {
                        supervisor.reconcile().await?;
                    }
                    settings
                } else {
                    supervisor.stop(&row.id).await?;
                    // Resolution may have persisted magnet file_priorities while stopping.
                    let current = supervisor.db.row(&row.id)?.expect("existing torrent");
                    let settings = patch_row_settings(&current, values)?;
                    let validated = validate_settings(&current, &settings);
                    let updated = validated.and_then(|()| {
                        supervisor.db.settings(&row.id, &settings)?;
                        Ok(settings)
                    });
                    supervisor.reconcile().await?;
                    updated?
                };
                Ok(serde_json::to_value(settings)?)
            }
            Request::Export { id } => {
                use base64::Engine;
                let row = find(&supervisor.db, &id)?;
                let meta = row
                    .parsed
                    .as_deref()
                    .ok_or_else(|| Error::Invalid("metadata is not available".into()))?;
                let encoded = base64::engine::general_purpose::STANDARD.encode(meta.source_bytes());
                Ok(json!({
                    "id": row.id,
                    "name": String::from_utf8_lossy(meta.name()),
                    "metainfo": encoded,
                }))
            }
            Request::Files { id } => {
                let row = find(&supervisor.db, &id)?;
                let meta = row
                    .parsed
                    .as_deref()
                    .ok_or_else(|| Error::Invalid("metadata is not available".into()))?;
                let priorities =
                    FileSelection::from_priorities(meta.layout(), &row.settings.file_priorities)?;
                let mut destination = json!({"kind":"local","directory":row.output_dir});
                let planned;
                let paths = if row.remote {
                    destination = json!({"kind":"s3"});
                    if let Some(header) = supervisor.db.remote_load(&row.id)? {
                        let binding = header.binding;
                        destination = json!({"kind":"s3","endpoint":binding.endpoint,"bucket":binding.bucket,"prefix":binding.prefix});
                    } else if let Some(config) = &supervisor.config.remote_storage {
                        destination = json!({"kind":"s3","endpoint":config.endpoint,"bucket":config.bucket,"prefix":config.prefix.trim_matches('/')});
                    }
                    &[][..]
                } else if let Some(binding) = &row.created_files {
                    binding.paths()
                } else {
                    planned = spill::engine::provisioning::planned_paths(meta).ok();
                    planned.as_deref().unwrap_or_default()
                };
                let verified = supervisor.file_verified_bytes(&row)?;
                let mut paths = paths.iter();
                let files = meta.layout().files().iter().enumerate().map(|(index,f)| {
                    let final_path = (f.kind() == spill::protocol::metainfo::FileKind::Data)
                        .then(|| paths.next().map(|path| row.output_dir.join(path)))
                        .flatten();
                    json!({"index":index,"path":f.path().iter().map(|s|String::from_utf8_lossy(s)).collect::<Vec<_>>().join("/"),
                        "final_path":final_path,"padding":f.kind() == spill::protocol::metainfo::FileKind::Padding,
                        "length":f.length(),"verified_bytes":verified[index],"priority":priorities.file_priorities()[index]})
                }).collect::<Vec<_>>();
                Ok(json!({"id":row.id,"destination":destination,"files":files}))
            }
            Request::Subscribe {
                uri,
                output_dir,
                remote,
                retention,
                poll_interval_secs,
                paused,
                settings,
            } => {
                if remote && output_dir.is_some() {
                    return Err(Error::Invalid(
                        "remote storage cannot use output_dir".into(),
                    ));
                }
                if output_dir.as_ref().is_some_and(|path| !path.is_absolute()) {
                    return Err(Error::Invalid("output_dir must be absolute".into()));
                }
                if remote && supervisor.config.remote_storage.is_none() {
                    return Err(Error::Invalid(
                        "remote storage is not configured in this daemon".into(),
                    ));
                }
                let mutable =
                    spill::protocol::magnet::MutableMagnet::parse(&uri, Default::default())
                        .map_err(|e| Error::Invalid(e.to_string()))?;
                let probe = mutable.resolve_uri(&spill::protocol::magnet::Bep46Payload {
                    info_hash: spill::protocol::identity::InfoHashV1::from_bytes([0; 20]),
                    name: None,
                });
                spill::protocol::magnet::Magnet::parse(&probe, Default::default())
                    .map_err(|e| Error::Invalid(e.to_string()))?;
                let retention = retention.unwrap_or_default();
                if remote && retention == Retention::DeletePayload {
                    return Err(Error::Invalid(
                        "remote storage does not support delete_payload retention".into(),
                    ));
                }
                let poll_interval_secs = poll_interval_secs.unwrap_or(1800);
                if poll_interval_secs < 60 {
                    return Err(Error::Invalid(
                        "poll_interval_secs must be at least 60".into(),
                    ));
                }
                let settings = patch_settings(&supervisor.config.defaults, settings)?;
                settings.validate()?;
                if !settings.file_priorities.is_empty() {
                    return Err(Error::Invalid(
                        "file_priorities cannot be set on a subscription".into(),
                    ));
                }
                let output_dir =
                    output_dir.unwrap_or_else(|| supervisor.config.download_dir.clone());
                if !remote {
                    std::fs::create_dir_all(&output_dir)?;
                }
                let sub = Subscription {
                    target: encoding::hex_key(mutable.target().0),
                    pubkey: encoding::hex_key(*mutable.public_key()),
                    salt: mutable.salt().to_vec(),
                    uri,
                    name: mutable
                        .display_name()
                        .map(|n| String::from_utf8_lossy(n).into_owned()),
                    output_dir,
                    remote,
                    retention,
                    poll_interval_secs,
                    paused,
                    settings,
                    seq: None,
                    signed_value: None,
                    signature: None,
                    current_torrent_id: None,
                    current_torrent_owned: false,
                    added_at: crate::catalog::now(),
                    last_checked_at: None,
                    last_updated_at: None,
                    last_reannounced_at: None,
                    last_error: None,
                };
                supervisor.db.insert_subscription(&sub)?;
                if !paused {
                    self.bep46.wake_polls();
                }
                Ok(subscription_view(&sub))
            }
            Request::Subscriptions => {
                let subs = supervisor.db.subscriptions()?;
                Ok(json!({
                    "subscriptions": subs.iter().map(subscription_view).collect::<Vec<_>>(),
                }))
            }
            Request::PauseSubscription { id } => {
                let sub = find_subscription(&supervisor.db, &id)?;
                let updated = supervisor
                    .db
                    .set_subscription_paused(&sub.target, true)?
                    .ok_or_else(|| Error::MissingSubscription(id))?;
                self.bep46.cancel_pending_poll(&updated.target);
                Ok(subscription_view(&updated))
            }
            Request::ResumeSubscription { id } => {
                let sub = find_subscription(&supervisor.db, &id)?;
                let updated = supervisor
                    .db
                    .set_subscription_paused(&sub.target, false)?
                    .ok_or_else(|| Error::MissingSubscription(id))?;
                self.bep46.request_poll(&updated.target);
                Ok(subscription_view(&updated))
            }
            Request::Publications => {
                let pubs = supervisor.db.publications()?;
                Ok(json!({
                    "publications": pubs.iter().map(publication_view).collect::<Vec<_>>(),
                }))
            }
            Request::RefreshSubscription { .. }
            | Request::Unsubscribe { .. }
            | Request::Publish { .. }
            | Request::Unpublish { .. } => {
                unreachable!("handled before acquiring supervisor lock")
            }
            Request::Remove { id, delete_payload } => {
                let row = find(&supervisor.db, &id)?;
                if row.remote && delete_payload {
                    return Err(Error::Invalid(
                        "remote payload deletion is not supported".into(),
                    ));
                }
                supervisor.db.intent(
                    &row.id,
                    if delete_payload {
                        Intent::RemoveDelete
                    } else {
                        Intent::RemoveKeep
                    },
                )?;
                let deleted_payload = supervisor.remove(&row.id, delete_payload).await?;
                supervisor.reconcile().await?;
                Ok(
                    json!({"removed":row.id,"delete_payload":delete_payload,"deleted_payload":deleted_payload}),
                )
            }
            action => {
                let (id, intent) = match action {
                    Request::Pause { id } => (id, Intent::Paused),
                    Request::Resume { id } => (id, Intent::Run),
                    Request::Recheck { id } => (id, Intent::Recheck),
                    _ => unreachable!(),
                };
                let row = find(&supervisor.db, &id)?;
                if row.remote && intent == Intent::Recheck {
                    return Err(Error::Invalid("remote recheck is not supported".into()));
                }
                supervisor.db.intent(&row.id, intent.clone())?;
                if !(intent == Intent::Run && supervisor.is_running_transfer(&row.id)) {
                    supervisor.stop(&row.id).await?;
                }
                supervisor.reconcile().await?;
                Ok(json!({"id":row.id,"intent":intent}))
            }
        }
    }
}
fn patch_row_settings(row: &Row, mut values: Map<String, Value>) -> Result<Settings, Error> {
    if let Some(Value::Object(sparse)) = values.get("file_priorities") {
        let meta = row
            .parsed
            .as_deref()
            .ok_or_else(|| Error::Invalid("wait for metadata before selecting files".into()))?;
        let mut priorities =
            FileSelection::from_priorities(meta.layout(), &row.settings.file_priorities)?
                .file_priorities()
                .to_vec();
        let len = priorities.len();
        for (key, value) in sparse {
            let index: usize = key.parse().map_err(|_| {
                Error::Invalid(format!("invalid file index '{key}' in file_priorities"))
            })?;
            let slot = priorities.get_mut(index).ok_or_else(|| {
                Error::Invalid(format!(
                    "file index {index} out of range (manifest has {len} entries)"
                ))
            })?;
            *slot = serde_json::from_value(value.clone())?;
        }
        values.insert("file_priorities".into(), serde_json::to_value(priorities)?);
    }
    patch_settings(&row.settings, values)
}
fn patch_settings(base: &Settings, mut values: Map<String, Value>) -> Result<Settings, Error> {
    if let Some(Value::Array(items)) = values.get("tracker_tiers")
        && !items.is_empty()
        && items.iter().all(Value::is_string)
    {
        let tiers: Vec<Value> = items
            .iter()
            .cloned()
            .map(|url| Value::Array(vec![url]))
            .collect();
        values.insert("tracker_tiers".into(), Value::Array(tiers));
    }
    let mut settings = serde_json::to_value(base)?;
    settings.as_object_mut().unwrap().extend(values);
    Ok(serde_json::from_value(settings)?)
}
fn magnet_selection(
    row: &Row,
    magnet: &spill::protocol::magnet::Magnet,
) -> Result<Option<(Settings, Option<String>)>, Error> {
    use spill::engine::selection::FilePriority;
    let ranges = magnet.select_only().expect("select-only duplicate");
    let mut settings = row.settings.clone();
    let mut uri = row.magnet.clone();
    if let Some(meta) = &row.parsed {
        let selected = FileSelection::select_only(meta.layout(), ranges);
        let mut priorities = if settings.file_priorities.is_empty() {
            FileSelection::all(meta.layout()).file_priorities().to_vec()
        } else {
            settings.file_priorities.clone()
        };
        let mut changed = false;
        for (priority, selected) in priorities.iter_mut().zip(selected.file_priorities()) {
            if *priority == FilePriority::Skip && *selected == FilePriority::Normal {
                *priority = FilePriority::Normal;
                changed = true;
            }
        }
        if !changed {
            return Ok(None);
        }
        settings.file_priorities = priorities;
    } else {
        let uri = uri.as_mut().expect("unresolved magnet");
        let original = spill::protocol::magnet::Magnet::parse(uri, Default::default())
            .map_err(|e| Error::Invalid(e.to_string()))?;
        let Some(previous) = original.select_only() else {
            return Ok(None);
        };
        if ranges.iter().all(|range| {
            previous
                .iter()
                .any(|old| old.start() <= range.start() && old.end() >= range.end())
        }) {
            return Ok(None);
        }
        for parameter in magnet.parameters().iter().filter(|p| p.key() == b"so") {
            uri.push_str("&so=");
            uri.push_str(std::str::from_utf8(parameter.value()).expect("validated selection"));
        }
        let limits = spill::protocol::magnet::Limits::default();
        if uri.len() > limits.max_input_bytes || uri[8..].split('&').count() > limits.max_parameters
        {
            return Err(Error::Invalid(
                "merged magnet selection exceeds URI limits".into(),
            ));
        }
    }
    Ok(Some((settings, uri)))
}

fn validate_settings(row: &Row, settings: &Settings) -> Result<(), Error> {
    settings.validate()?;
    if row.parsed.as_ref().is_some_and(|meta| meta.is_private()) {
        if settings.dht || settings.pex {
            return Err(Error::Invalid(
                "DHT and PEX are disabled for private torrents".into(),
            ));
        }
        if settings.announce_all_tiers {
            return Err(Error::Invalid(
                "announce_all_tiers is disabled for private torrents".into(),
            ));
        }
    }
    if !settings.file_priorities.is_empty() {
        let meta = row
            .parsed
            .as_deref()
            .ok_or_else(|| Error::Invalid("wait for metadata before selecting files".into()))?;
        FileSelection::new(meta.layout(), &settings.file_priorities)?;
    }
    Ok(())
}
const MAX_REQUEST: usize = spill::engine::profile::MAX_META.div_ceil(3) * 4 + 4096;
pub async fn unix_client(stream: tokio::net::UnixStream, control: Control) -> io::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut read = BufReader::new(read);
    let mut bytes = Vec::new();
    // read_until is bounded by take, including clients that never send a newline.
    use tokio::io::AsyncReadExt;
    let length = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        (&mut read)
            .take(MAX_REQUEST as u64 + 1)
            .read_until(b'\n', &mut bytes),
    )
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    let response = if length > MAX_REQUEST || bytes.last() != Some(&b'\n') {
        Response::from_result(Err(Error::Invalid("invalid or oversized request".into())))
    } else {
        match serde_json::from_slice(&bytes) {
            Ok(request) => control.handle(request).await,
            Err(e) => Response::from_result(Err(Error::Json(e))),
        }
    };
    let mut bytes = serde_json::to_vec(&response)?;
    bytes.push(b'\n');
    write.write_all(&bytes).await
}
