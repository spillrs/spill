use super::{Catalog, Error, Result};
use rusqlite::{
    Connection, OptionalExtension, ToSql, TransactionBehavior, params,
    types::{FromSql, FromSqlError, FromSqlResult, ToSqlOutput, ValueRef},
};
use serde::{Deserialize, Serialize};
use spill::protocol::dht::mutable::SIGNATURE_LEN;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationState {
    Pending,
    Published,
    Conflict,
}

impl ToSql for PublicationState {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Pending => "pending",
            Self::Published => "published",
            Self::Conflict => "conflict",
        }
        .into())
    }
}

impl FromSql for PublicationState {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_str()? {
            "pending" => Ok(Self::Pending),
            "published" => Ok(Self::Published),
            "conflict" => Ok(Self::Conflict),
            text => Err(FromSqlError::Other(
                format!("invalid publication state: {text}").into(),
            )),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Publication {
    pub target: String,
    pub pubkey: String,
    pub salt: Vec<u8>,
    pub torrent_id: String,
    pub info_hash: String,
    pub name: Option<String>,
    pub seq: i64,
    pub signed_value: Vec<u8>,
    pub signature: [u8; SIGNATURE_LEN],
    pub cas_seq: Option<i64>,
    pub state: PublicationState,
    pub republish_interval_secs: u64,
    pub created_at: u64,
    pub last_published_at: Option<u64>,
    pub last_stored_nodes: u64,
    pub last_cas_conflicts: u64,
    pub last_seq_conflicts: u64,
    pub last_error: Option<String>,
}

pub struct PublicationOutcome<'a> {
    pub state: PublicationState,
    pub cas_seq: Option<i64>,
    pub published_at: Option<u64>,
    pub stored_nodes: u64,
    pub cas_conflicts: u64,
    pub seq_conflicts: u64,
    pub observed_seq: Option<i64>,
    pub error: Option<&'a str>,
}

pub enum UnpublishError {
    Missing,
    KeyShared,
    Catalog(Error),
}

impl From<Error> for UnpublishError {
    fn from(error: Error) -> Self {
        Self::Catalog(error)
    }
}

impl From<rusqlite::Error> for UnpublishError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(Error::Sql(error))
    }
}

const PUBLICATION_COLUMNS: &str = "target,pubkey,salt,torrent_id,info_hash,name,seq,signed_value,signature,cas_seq,state,republish_interval_secs,created_at,last_published_at,last_stored_nodes,last_cas_conflicts,last_seq_conflicts,last_error";

fn decode_publication(row: &rusqlite::Row<'_>) -> rusqlite::Result<Publication> {
    let sig_bytes: Vec<u8> = row.get(8)?;
    let signature: [u8; SIGNATURE_LEN] = sig_bytes.as_slice().try_into().map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            8,
            rusqlite::types::Type::Blob,
            "expected 64-byte signature".into(),
        )
    })?;
    Ok(Publication {
        target: row.get(0)?,
        pubkey: row.get(1)?,
        salt: row.get(2)?,
        torrent_id: row.get(3)?,
        info_hash: row.get(4)?,
        name: row.get(5)?,
        seq: row.get(6)?,
        signed_value: row.get(7)?,
        signature,
        cas_seq: row.get(9)?,
        state: row.get(10)?,
        republish_interval_secs: row.get(11)?,
        created_at: row.get(12)?,
        last_published_at: row.get(13)?,
        last_stored_nodes: row.get(14)?,
        last_cas_conflicts: row.get(15)?,
        last_seq_conflicts: row.get(16)?,
        last_error: row.get(17)?,
    })
}

fn read_publication(c: &Connection, target: &str) -> Result<Option<Publication>> {
    let sql = format!("SELECT {PUBLICATION_COLUMNS} FROM publications WHERE target=?1");
    Ok(c.query_row(&sql, [target], decode_publication).optional()?)
}

impl Catalog {
    pub fn publications(&self) -> Result<Vec<Publication>> {
        let state = self.0.lock().unwrap();
        let sql =
            format!("SELECT {PUBLICATION_COLUMNS} FROM publications ORDER BY created_at, target");
        let mut stmt = state.connection.prepare(&sql)?;
        let rows = stmt
            .query_map([], decode_publication)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn publication(&self, target: &str) -> Result<Option<Publication>> {
        let state = self.0.lock().unwrap();
        read_publication(&state.connection, target)
    }

    pub fn publication_max_seq(&self, target: &str) -> Result<Option<i64>> {
        let state = self.0.lock().unwrap();
        let active: Option<i64> = state
            .connection
            .query_row(
                "SELECT seq FROM publications WHERE target=?1",
                [target],
                |r| r.get(0),
            )
            .optional()?;
        let history: Option<i64> = state
            .connection
            .query_row(
                "SELECT last_seq FROM publication_seq_history WHERE target=?1",
                [target],
                |r| r.get(0),
            )
            .optional()?;
        Ok(match (active, history) {
            (Some(a), Some(h)) => Some(a.max(h)),
            (Some(a), None) => Some(a),
            (None, Some(h)) => Some(h),
            (None, None) => None,
        })
    }

    pub fn upsert_pending_publication(&self, pub_row: &Publication) -> Result<()> {
        let mut state = self.0.lock().unwrap();
        let tx = state
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO publications(target,pubkey,salt,torrent_id,info_hash,name,seq,signed_value,signature,cas_seq,state,republish_interval_secs,created_at,last_published_at,last_stored_nodes,last_cas_conflicts,last_seq_conflicts,last_error) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18) ON CONFLICT(target) DO UPDATE SET torrent_id=excluded.torrent_id,info_hash=excluded.info_hash,name=excluded.name,seq=excluded.seq,signed_value=excluded.signed_value,signature=excluded.signature,cas_seq=excluded.cas_seq,state=excluded.state,republish_interval_secs=excluded.republish_interval_secs,last_error=excluded.last_error",
            params![
                pub_row.target,
                pub_row.pubkey,
                pub_row.salt,
                pub_row.torrent_id,
                pub_row.info_hash,
                pub_row.name,
                pub_row.seq,
                pub_row.signed_value,
                pub_row.signature.as_slice(),
                pub_row.cas_seq,
                pub_row.state,
                pub_row.republish_interval_secs,
                pub_row.created_at,
                pub_row.last_published_at,
                pub_row.last_stored_nodes,
                pub_row.last_cas_conflicts,
                pub_row.last_seq_conflicts,
                pub_row.last_error,
            ],
        )?;
        tx.execute(
            "INSERT INTO publication_seq_history(target,pubkey,salt,last_seq) VALUES(?1,?2,?3,?4) ON CONFLICT(target) DO UPDATE SET last_seq=MAX(last_seq, excluded.last_seq)",
            params![pub_row.target, pub_row.pubkey, pub_row.salt, pub_row.seq],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn record_publication_outcome(
        &self,
        target: &str,
        expected_seq: i64,
        outcome: &PublicationOutcome<'_>,
    ) -> Result<Option<Publication>> {
        let mut state = self.0.lock().unwrap();
        let tx = state
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let updated = tx.execute(
            "UPDATE publications SET state=?3,cas_seq=?4,last_published_at=COALESCE(?5,last_published_at),last_stored_nodes=?6,last_cas_conflicts=?7,last_seq_conflicts=?8,last_error=?9 WHERE target=?1 AND seq=?2",
            params![
                target,
                expected_seq,
                outcome.state,
                outcome.cas_seq,
                outcome.published_at,
                outcome.stored_nodes,
                outcome.cas_conflicts,
                outcome.seq_conflicts,
                outcome.error,
            ],
        )?;
        if updated == 0 {
            return Ok(None);
        }
        if let Some(observed_seq) = outcome.observed_seq {
            tx.execute(
                "INSERT INTO publication_seq_history(target,pubkey,salt,last_seq) SELECT target,pubkey,salt,?2 FROM publications WHERE target=?1 ON CONFLICT(target) DO UPDATE SET last_seq=MAX(last_seq, excluded.last_seq)",
                params![target, observed_seq],
            )?;
        }
        let row = read_publication(&tx, target)?;
        tx.commit()?;
        Ok(row)
    }

    pub fn record_publication_error(
        &self,
        target: &str,
        expected_seq: i64,
        error: &str,
    ) -> Result<()> {
        let state = self.0.lock().unwrap();
        state.connection.execute(
            "UPDATE publications SET last_error=?3 WHERE target=?1 AND seq=?2",
            params![target, expected_seq, error],
        )?;
        Ok(())
    }

    pub fn delete_publication(
        &self,
        target: &str,
        require_unshared_key: bool,
    ) -> std::result::Result<Publication, UnpublishError> {
        let mut state = self.0.lock().unwrap();
        let tx = state
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(pub_row) = read_publication(&tx, target)? else {
            return Err(UnpublishError::Missing);
        };
        if require_unshared_key {
            let shared: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM publications WHERE pubkey=?1 AND target!=?2)",
                params![pub_row.pubkey, target],
                |r| r.get(0),
            )?;
            if shared {
                return Err(UnpublishError::KeyShared);
            }
        }
        // Retain publication_seq_history so sequence numbers are never reused after DHT expiry.
        tx.execute("DELETE FROM publications WHERE target=?1", [target])?;
        tx.commit()?;
        Ok(pub_row)
    }
}
