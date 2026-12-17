use super::{
    Catalog, Checkpoint, Error, Intent, ProgressSummary, Result, Row, State, insert_row_sql,
    load_pending_retirements, update_intent_sql,
};
use crate::{encoding, settings::Settings};
use rusqlite::{
    Connection, OptionalExtension, ToSql, TransactionBehavior, params,
    types::{FromSql, FromSqlError, FromSqlResult, ToSqlOutput, ValueRef},
};
use serde::{Deserialize, Serialize};
use spill::protocol::{
    dht::mutable::{MutableItem, SIGNATURE_LEN},
    identity::TorrentIdentity,
    magnet::Bep46Payload,
};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Retention {
    #[default]
    Keep,
    Remove,
    #[value(name = "delete-payload", alias = "delete_payload")]
    DeletePayload,
}

impl ToSql for Retention {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Keep => "keep",
            Self::Remove => "remove",
            Self::DeletePayload => "delete_payload",
        }
        .into())
    }
}

impl FromSql for Retention {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_str()? {
            "keep" => Ok(Self::Keep),
            "remove" => Ok(Self::Remove),
            "delete_payload" => Ok(Self::DeletePayload),
            text => Err(FromSqlError::Other(
                format!("invalid subscription retention: {text}").into(),
            )),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Subscription {
    pub target: String,
    pub pubkey: String,
    pub salt: Vec<u8>,
    pub uri: String,
    pub name: Option<String>,
    pub output_dir: PathBuf,
    pub remote: bool,
    pub retention: Retention,
    pub poll_interval_secs: u64,
    pub paused: bool,
    pub settings: Settings,
    pub seq: Option<i64>,
    pub signed_value: Option<Vec<u8>>,
    pub signature: Option<[u8; SIGNATURE_LEN]>,
    pub current_torrent_id: Option<String>,
    pub current_torrent_owned: bool,
    pub added_at: u64,
    pub last_checked_at: Option<u64>,
    pub last_updated_at: Option<u64>,
    pub last_reannounced_at: Option<u64>,
    pub last_error: Option<String>,
}

pub struct SubscriptionUpdate {
    pub subscription: Subscription,
    pub need_reconcile: bool,
    pub retirement_scheduled: bool,
}

pub struct ExecutedRetirement {
    pub intent: Intent,
    pub version_parent: Option<PathBuf>,
}

pub enum UnsubscribeError {
    Missing,
    NotOwned,
    Shared,
    RemoteDelete,
    Catalog(Error),
}

impl From<Error> for UnsubscribeError {
    fn from(error: Error) -> Self {
        Self::Catalog(error)
    }
}

impl From<rusqlite::Error> for UnsubscribeError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(Error::Sql(error))
    }
}

const SUBSCRIPTION_COLUMNS: &str = "target,pubkey,salt,uri,name,output_dir,remote,retention,poll_interval_secs,paused,settings,seq,signed_value,signature,current_torrent_id,current_torrent_owned,added_at,last_checked_at,last_updated_at,last_reannounced_at,last_error";

fn decode_subscription(row: &rusqlite::Row<'_>) -> rusqlite::Result<Subscription> {
    let settings_json: String = row.get(10)?;
    let settings: Settings = serde_json::from_str(&settings_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(10, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let signature: Option<Vec<u8>> = row.get(13)?;
    let signature = signature
        .map(|bytes| {
            <[u8; SIGNATURE_LEN]>::try_from(bytes.as_slice()).map_err(|_| {
                rusqlite::Error::FromSqlConversionFailure(
                    13,
                    rusqlite::types::Type::Blob,
                    "expected 64-byte signature".into(),
                )
            })
        })
        .transpose()?;
    Ok(Subscription {
        target: row.get(0)?,
        pubkey: row.get(1)?,
        salt: row.get(2)?,
        uri: row.get(3)?,
        name: row.get(4)?,
        output_dir: PathBuf::from(row.get::<_, String>(5)?),
        remote: row.get(6)?,
        retention: row.get(7)?,
        poll_interval_secs: row.get(8)?,
        paused: row.get(9)?,
        settings,
        seq: row.get(11)?,
        signed_value: row.get(12)?,
        signature,
        current_torrent_id: row.get(14)?,
        current_torrent_owned: row.get(15)?,
        added_at: row.get(16)?,
        last_checked_at: row.get(17)?,
        last_updated_at: row.get(18)?,
        last_reannounced_at: row.get(19)?,
        last_error: row.get(20)?,
    })
}

fn read_subscription(c: &Connection, target: &str) -> Result<Option<Subscription>> {
    let sql = format!("SELECT {SUBSCRIPTION_COLUMNS} FROM subscriptions WHERE target=?1");
    Ok(c.query_row(&sql, [target], decode_subscription)
        .optional()?)
}

impl Catalog {
    pub fn insert_subscription(&self, sub: &Subscription) -> Result<()> {
        let state = self.0.lock().unwrap();
        let settings = serde_json::to_string(&sub.settings)?;
        let result = state.connection.execute(
            "INSERT INTO subscriptions(target,pubkey,salt,uri,name,output_dir,remote,retention,poll_interval_secs,paused,settings,seq,signed_value,signature,current_torrent_id,current_torrent_owned,added_at,last_checked_at,last_updated_at,last_reannounced_at,last_error) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)",
            params![
                sub.target,
                sub.pubkey,
                sub.salt,
                sub.uri,
                sub.name,
                sub.output_dir.to_string_lossy(),
                sub.remote,
                sub.retention,
                sub.poll_interval_secs,
                sub.paused,
                settings,
                sub.seq,
                sub.signed_value,
                sub.signature.as_ref().map(|s| s.as_slice()),
                sub.current_torrent_id,
                sub.current_torrent_owned,
                sub.added_at,
                sub.last_checked_at,
                sub.last_updated_at,
                sub.last_reannounced_at,
                sub.last_error,
            ],
        );
        match result {
            Ok(_) => Ok(()),
            Err(rusqlite::Error::SqliteFailure(err, _))
                if err.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
                    || err.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE =>
            {
                Err(Error::Duplicate)
            }
            Err(err) => Err(Error::Sql(err)),
        }
    }

    pub fn subscriptions(&self) -> Result<Vec<Subscription>> {
        let state = self.0.lock().unwrap();
        let sql =
            format!("SELECT {SUBSCRIPTION_COLUMNS} FROM subscriptions ORDER BY added_at, target");
        let mut stmt = state.connection.prepare(&sql)?;
        let rows = stmt
            .query_map([], decode_subscription)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn subscription(&self, target: &str) -> Result<Option<Subscription>> {
        let state = self.0.lock().unwrap();
        read_subscription(&state.connection, target)
    }

    pub fn set_subscription_paused(
        &self,
        target: &str,
        paused: bool,
    ) -> Result<Option<Subscription>> {
        let mut state = self.0.lock().unwrap();
        let tx = state
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let updated = tx.execute(
            "UPDATE subscriptions SET paused=?2 WHERE target=?1",
            params![target, paused],
        )?;
        if updated == 0 {
            return Ok(None);
        }
        let sub = read_subscription(&tx, target)?;
        tx.commit()?;
        Ok(sub)
    }

    pub fn record_subscription_check(
        &self,
        target: &str,
        interactive: bool,
        checked_at: u64,
        error: Option<&str>,
    ) -> Result<Option<Subscription>> {
        let mut state = self.0.lock().unwrap();
        let tx = state
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(sub) = read_subscription(&tx, target)? else {
            return Ok(None);
        };
        if !interactive && sub.paused {
            return Ok(Some(sub));
        }
        tx.execute(
            "UPDATE subscriptions SET last_checked_at=?2,last_error=?3 WHERE target=?1",
            params![target, checked_at, error],
        )?;
        let sub = read_subscription(&tx, target)?;
        tx.commit()?;
        Ok(sub)
    }

    pub fn record_subscription_reannounce(&self, target: &str, reannounced_at: u64) -> Result<()> {
        let state = self.0.lock().unwrap();
        state.connection.execute(
            "UPDATE subscriptions SET last_reannounced_at=?2 WHERE target=?1",
            params![target, reannounced_at],
        )?;
        Ok(())
    }

    pub fn apply_subscription_update(
        &self,
        interactive: bool,
        item: &MutableItem,
        payload: &Bep46Payload,
        resolved_uri: &str,
        version_dir: PathBuf,
        now_ts: u64,
    ) -> Result<Option<SubscriptionUpdate>> {
        let mut state = self.0.lock().unwrap();
        let target = encoding::hex_key(item.target().0);
        let expected_pubkey = encoding::hex_key(*item.public_key());
        let new_identity = TorrentIdentity::V1(payload.info_hash);
        let v1_hex = new_identity.to_string();

        let (updated, inserted_row, retirements_changed, retirement_scheduled, pending_retirements) = {
            let State {
                connection,
                rows,
                by_id,
                by_hash,
                ..
            } = &mut *state;
            let existing_torrent_id = by_id
                .get(&v1_hex)
                .or_else(|| by_hash.get(&v1_hex))
                .map(|seq| rows[seq].id.clone());

            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Some(sub) = read_subscription(&tx, &target)? else {
                return Ok(None);
            };
            if (!interactive && sub.paused)
                || sub.pubkey != expected_pubkey
                || sub.salt != item.salt()
            {
                return Ok(None);
            }
            if sub.seq.is_some_and(|current| item.seq() <= current) {
                tx.execute(
                    "UPDATE subscriptions SET last_checked_at=?2,last_error=NULL WHERE target=?1",
                    params![&target, now_ts],
                )?;
                let updated = read_subscription(&tx, &target)?.expect("updated subscription");
                tx.commit()?;
                return Ok(Some(SubscriptionUpdate {
                    subscription: updated,
                    need_reconcile: false,
                    retirement_scheduled: false,
                }));
            }

            let next_name = payload
                .name
                .as_deref()
                .map(|n| String::from_utf8_lossy(n).into_owned())
                .or_else(|| sub.name.clone());

            // Case 1: same info hash preserves current_torrent_id and ownership with no retirement.
            let same_torrent = sub
                .current_torrent_id
                .as_deref()
                .is_some_and(|cur| cur == v1_hex || existing_torrent_id.as_deref() == Some(cur));
            let mut inserted_row: Option<Row> = None;
            let mut retirements_changed = false;
            let mut retirement_scheduled = false;

            if same_torrent {
                tx.execute(
                    "UPDATE subscriptions SET seq=?2,signed_value=?3,signature=?4,name=?5,last_checked_at=?6,last_updated_at=?6,last_error=NULL WHERE target=?1",
                    params![
                        &target,
                        item.seq(),
                        item.value(),
                        item.signature().as_slice(),
                        next_name,
                        now_ts,
                    ],
                )?;
            } else {
                let (actual_new_id, new_owned) = if let Some(existing_id) = existing_torrent_id {
                    // Case 2: rollback to a torrent pending retirement for this subscription.
                    // User intent is never overwritten on supersession, so cancelling the
                    // pending retirement restores normal scheduling while preserving manual pause.
                    let cancelled = tx.execute(
                        "DELETE FROM subscription_retirements WHERE torrent_id=?1 AND subscription_target=?2",
                        params![existing_id, &target],
                    )?;
                    if cancelled > 0 {
                        retirements_changed = true;
                    }
                    // Case 3: otherwise link existing torrent unowned, leaving its settings/intent untouched.
                    (existing_id, cancelled > 0)
                } else {
                    // Case 4: insert a fresh subscription-owned torrent via the shared Row path.
                    let row = Row {
                        id: v1_hex.clone(),
                        identity: new_identity,
                        parsed: None,
                        magnet: Some(resolved_uri.to_owned()),
                        output_dir: if sub.remote {
                            sub.output_dir.clone()
                        } else {
                            version_dir
                        },
                        remote: sub.remote,
                        adopt_partial: false,
                        intent: Intent::Run,
                        settings: sub.settings.clone(),
                        checkpoint: Checkpoint::default(),
                        progress: ProgressSummary::default(),
                        created_files: None,
                        last_error: None,
                        retry_count: 0,
                        retry_at: 0,
                        added_at: now_ts,
                    };
                    insert_row_sql(&tx, &row)?;
                    inserted_row = Some(row);
                    (v1_hex, true)
                };

                tx.execute(
                    "UPDATE subscriptions SET seq=?2,signed_value=?3,signature=?4,name=?5,current_torrent_id=?6,current_torrent_owned=?7,last_checked_at=?8,last_updated_at=?8,last_error=NULL WHERE target=?1",
                    params![
                        &target,
                        item.seq(),
                        item.value(),
                        item.signature().as_slice(),
                        next_name,
                        actual_new_id,
                        new_owned,
                        now_ts,
                    ],
                )?;

                // Case 5: chain pending retirements and retire the previous owned torrent if configured.
                if let Some(old_id) = &sub.current_torrent_id {
                    tx.execute(
                        "UPDATE subscription_retirements SET replacement_torrent_id=?1 WHERE subscription_target=?2 AND replacement_torrent_id=?3",
                        params![actual_new_id, &target, old_id],
                    )?;
                    if sub.current_torrent_owned
                        && sub.retention != Retention::Keep
                        && old_id != &actual_new_id
                    {
                        let referenced_elsewhere: bool = tx.query_row(
                            "SELECT EXISTS(SELECT 1 FROM subscriptions WHERE current_torrent_id=?1 AND target!=?2)",
                            params![old_id, &target],
                            |r| r.get(0),
                        )?;
                        if !referenced_elsewhere {
                            tx.execute(
                                "INSERT OR REPLACE INTO subscription_retirements(torrent_id,subscription_target,replacement_torrent_id,action,created_at) VALUES(?1,?2,?3,?4,?5)",
                                params![old_id, &target, actual_new_id, sub.retention, now_ts],
                            )?;
                            retirements_changed = true;
                            retirement_scheduled = true;
                        }
                    }
                }
            }

            let updated = read_subscription(&tx, &target)?.expect("updated subscription");
            let pending_retirements = if retirements_changed {
                Some(load_pending_retirements(&tx)?)
            } else {
                None
            };
            tx.commit()?;
            (
                updated,
                inserted_row,
                retirements_changed,
                retirement_scheduled,
                pending_retirements,
            )
        };

        let mut need_reconcile = retirements_changed;
        if let Some(pending) = pending_retirements {
            state.pending_retirements = pending;
        }
        if let Some(row) = inserted_row {
            State::cache_insert(&mut state, row);
            need_reconcile = true;
        }
        Ok(Some(SubscriptionUpdate {
            subscription: updated,
            need_reconcile,
            retirement_scheduled,
        }))
    }

    pub fn pending_retirements(&self) -> std::collections::HashSet<String> {
        self.0.lock().unwrap().pending_retirements.clone()
    }

    pub fn owned_subscription_version_parent(&self, torrent_id: &str) -> Result<Option<PathBuf>> {
        let state = self.0.lock().unwrap();
        let row: Option<(String, String)> = state
            .connection
            .query_row(
                "SELECT output_dir,target FROM subscriptions WHERE current_torrent_id=?1 AND current_torrent_owned=1 AND remote=0 LIMIT 1",
                [torrent_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        Ok(row.map(|(dir, target)| PathBuf::from(dir).join(&target[..16])))
    }

    pub fn pending_retirement_ids(&self) -> Result<Vec<String>> {
        let state = self.0.lock().unwrap();
        let mut stmt = state
            .connection
            .prepare("SELECT torrent_id FROM subscription_retirements ORDER BY created_at")?;
        let ids = stmt
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(ids)
    }

    pub fn execute_subscription_retirement(
        &self,
        torrent_id: &str,
    ) -> Result<Option<ExecutedRetirement>> {
        let mut state = self.0.lock().unwrap();
        let executed = {
            let State {
                connection,
                rows,
                by_id,
                ..
            } = &mut *state;
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let retirement: Option<(String, Retention, String, String, bool)> = tx
                .query_row(
                    "SELECT r.replacement_torrent_id,r.action,s.output_dir,s.target,s.remote FROM subscription_retirements r JOIN subscriptions s ON s.target=r.subscription_target WHERE r.torrent_id=?1",
                    [torrent_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
                )
                .optional()?;
            let Some((replacement_id, action, sub_output_dir, sub_target, remote)) = retirement
            else {
                return Ok(None);
            };
            let Some(replacement) = by_id.get(&replacement_id).map(|seq| &rows[seq]) else {
                return Ok(None);
            };
            let ready = match action {
                Retention::Remove => replacement.parsed.is_some(),
                Retention::DeletePayload => replacement.checkpoint.complete,
                Retention::Keep => unreachable!("keep never enters subscription_retirements"),
            };
            if !ready {
                return Ok(None);
            }
            let still_current: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM subscriptions WHERE current_torrent_id=?1)",
                [torrent_id],
                |r| r.get(0),
            )?;
            if still_current {
                tx.execute(
                    "DELETE FROM subscription_retirements WHERE torrent_id=?1",
                    [torrent_id],
                )?;
                tx.commit()?;
                state.pending_retirements.remove(torrent_id);
                return Ok(None);
            }
            let intent = match action {
                Retention::DeletePayload => Intent::RemoveDelete,
                Retention::Remove => Intent::RemoveKeep,
                Retention::Keep => unreachable!("keep never enters subscription_retirements"),
            };
            let version_parent = (action == Retention::DeletePayload && !remote)
                .then(|| PathBuf::from(sub_output_dir).join(&sub_target[..16]));
            update_intent_sql(&tx, torrent_id, &intent)?;
            tx.execute(
                "DELETE FROM subscription_retirements WHERE torrent_id=?1",
                [torrent_id],
            )?;
            tx.commit()?;
            ExecutedRetirement {
                intent,
                version_parent,
            }
        };
        state.pending_retirements.remove(torrent_id);
        State::cache_intent(&mut state, torrent_id, executed.intent.clone());
        Ok(Some(executed))
    }

    pub fn delete_subscription(
        &self,
        target: &str,
        remove_torrent: bool,
        delete_payload: bool,
    ) -> std::result::Result<(Subscription, Option<(String, Intent)>), UnsubscribeError> {
        let mut state = self.0.lock().unwrap();
        let (sub, torrent_action, pending_retirements) = {
            let State {
                connection,
                rows,
                by_id,
                ..
            } = &mut *state;
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Some(sub) = read_subscription(&tx, target)? else {
                return Err(UnsubscribeError::Missing);
            };
            let remove = remove_torrent || delete_payload;
            let torrent_action = if remove {
                let Some(current_id) = sub.current_torrent_id.as_deref() else {
                    return Err(UnsubscribeError::NotOwned);
                };
                if !sub.current_torrent_owned {
                    return Err(UnsubscribeError::NotOwned);
                }
                let referenced_elsewhere: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM subscriptions WHERE current_torrent_id=?1 AND target!=?2)",
                    params![current_id, target],
                    |r| r.get(0),
                )?;
                if referenced_elsewhere {
                    return Err(UnsubscribeError::Shared);
                }
                if delete_payload && by_id.get(current_id).is_some_and(|seq| rows[seq].remote) {
                    return Err(UnsubscribeError::RemoteDelete);
                }
                let intent = if delete_payload {
                    Intent::RemoveDelete
                } else {
                    Intent::RemoveKeep
                };
                Some((current_id.to_owned(), intent))
            } else {
                None
            };
            tx.execute("DELETE FROM subscriptions WHERE target=?1", [target])?;
            if let Some((ref torrent_id, ref intent)) = torrent_action {
                update_intent_sql(&tx, torrent_id, intent)?;
            }
            let pending_retirements = load_pending_retirements(&tx)?;
            tx.commit()?;
            (sub, torrent_action, pending_retirements)
        };
        state.pending_retirements = pending_retirements;
        if let Some((ref torrent_id, ref intent)) = torrent_action {
            State::cache_intent(&mut state, torrent_id, intent.clone());
        }
        Ok((sub, torrent_action))
    }
}
