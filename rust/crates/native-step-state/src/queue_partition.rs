//! Partition and account scanning, partition leases, item peeks, role leases
//! and the scavenger, ported from
//! `pkg/execution/state/redis_state/{queue,queue_processor,queue_scavenge}.go`.
//! The Lua is Go's (expanded by build.rs).
//!
//! Callers pass the current time in Unix milliseconds (Go's injected clock).
//! Not ported here: paused and migrating functions, allow and deny lists,
//! partition and account priorities (every entry has Go's default, so the
//! weighted sample is a uniform shuffle) and the peek EWMA.

use crate::queue_item::{NIL_UUID, QueueItem};
use crate::queue_store::{QueueError, QueueKeys, QueueStore, keyed, new_lease, unknown};
use rand::{Rng, seq::SliceRandom};
use redis::{Script, Value, aio::ConnectionLike};
use serde::Deserialize;
use std::{sync::LazyLock, time::Duration};

/// Go `queue.PartitionSelectionMax`.
const PARTITION_SELECTION_MAX: usize = 100;
/// Go `queue.PartitionPeekMax`.
pub const PARTITION_PEEK_MAX: i64 = 300;
/// Go `queue.AbsolutePartitionPeekMax`.
const ABSOLUTE_PARTITION_PEEK_MAX: i64 = 1500;
/// Go `queue.AccountPeekMax`.
pub const ACCOUNT_PEEK_MAX: i64 = 30;
/// Go `queue.AbsoluteQueuePeekMax`.
const ABSOLUTE_QUEUE_PEEK_MAX: i64 = 5000;
/// Go `queue.ScavengePeekSize` and `ScavengeConcurrencyQueuePeekSize`.
pub const SCAVENGE_PEEK_SIZE: i64 = 100;
/// Go `queue.RoleLeaseMax`.
const ROLE_LEASE_MAX: Duration = Duration::from_secs(20);

macro_rules! go_script {
    ($name:ident, $file:literal) => {
        static $name: LazyLock<Script> =
            LazyLock::new(|| Script::new(include_str!(concat!(env!("OUT_DIR"), "/", $file))));
    };
}
go_script!(PARTITION_PEEK, "partitionPeek.lua");
go_script!(PARTITION_LEASE, "partitionLease.lua");
go_script!(PARTITION_REQUEUE, "partitionRequeue.lua");
go_script!(PEEK, "peek.lua");
go_script!(ACCOUNT_PEEK, "accountPeek.lua");
go_script!(CLEANUP_EMPTY_ACCOUNT, "cleanupEmptyAccount.lua");
go_script!(DROP_POINTER_IF_EMPTY, "dropPartitionPointerIfEmpty.lua");
go_script!(CONFIG_LEASE, "configLease.lua");

/// Go `queue.QueuePartition`: a function's queue or a system queue.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct QueuePartition {
    #[serde(default)]
    pub id: String,
    #[serde(rename = "queue", default)]
    pub queue_name: Option<String>,
    #[serde(rename = "wid", default)]
    pub function_id: Option<String>,
    #[serde(rename = "aID", default)]
    pub account_id: String,
    #[serde(rename = "leaseID", default)]
    pub lease_id: Option<String>,
    /// When the partition was last leased, in milliseconds.
    #[serde(default)]
    pub last: i64,
    /// Set when constraints pushed the partition into the future.
    #[serde(rename = "forceAtMS", default)]
    pub force_at_ms: i64,
}
impl QueuePartition {
    pub fn is_system(&self) -> bool {
        self.queue_name.as_deref().is_some_and(|q| !q.is_empty())
    }

    /// Go `Queue()`: the ID in the partition hash and pointer sets.
    pub fn queue(&self) -> &str {
        match (&self.queue_name, &self.function_id) {
            (Some(queue), _) if !queue.is_empty() => queue,
            (_, Some(function)) if self.id.is_empty() => function,
            _ => &self.id,
        }
    }

    fn account(&self) -> &str {
        match self.account_id.as_str() {
            "" => NIL_UUID,
            account => account,
        }
    }

    /// Go `partitionZsetKey`.
    fn ready_queue(&self, keys: &QueueKeys) -> String {
        match &self.function_id {
            _ if self.is_system() => keys.ready_queue(self.queue()),
            Some(function) => keys.ready_queue(function),
            None if self.id.is_empty() => keys.ready_queue("-"),
            None => keys.ready_queue(&self.id),
        }
    }
}

fn text(value: &Value) -> Option<String> {
    match value {
        Value::BulkString(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
        Value::SimpleString(text) => Some(text.clone()),
        _ => None,
    }
}

fn array(value: Value, operation: &str) -> Result<Vec<Value>, QueueError> {
    match value {
        Value::Array(values) => Ok(values),
        other => Err(QueueError::Invalid(format!(
            "unknown return from {operation}: {other:?}"
        ))),
    }
}

/// The `HMGET` values and their IDs, split into stored entries and IDs whose
/// entry is gone.
fn split(values: Value, ids: Value) -> Result<(Vec<String>, Vec<String>), QueueError> {
    let values = array(values, "peek")?;
    let ids = array(ids, "peek")?;
    let (mut found, mut missing) = (Vec::new(), Vec::new());
    for (value, id) in values.iter().zip(&ids) {
        match text(value) {
            Some(value) => found.push(value),
            None => missing
                .push(text(id).ok_or_else(|| QueueError::Invalid("nil pointer in queue".into()))?),
        }
    }
    Ok((found, missing))
}

impl<C> QueueStore<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    /// Go `PartitionPeek`: partitions of the global index due by `until_ms`.
    /// Sequential returns them earliest first, otherwise shuffled from a random
    /// offset so that consumers spread out.
    pub async fn partition_peek(
        &self,
        sequential: bool,
        until_ms: i64,
        limit: i64,
    ) -> Result<Vec<QueuePartition>, QueueError> {
        self.peek_partitions(None, sequential, until_ms, limit)
            .await
    }

    /// Go `PeekAccountPartitions`.
    pub async fn peek_account_partitions(
        &self,
        account: &str,
        sequential: bool,
        until_ms: i64,
        limit: i64,
    ) -> Result<Vec<QueuePartition>, QueueError> {
        self.peek_partitions(Some(account), sequential, until_ms, limit)
            .await
    }

    async fn peek_partitions(
        &self,
        account: Option<&str>,
        sequential: bool,
        until_ms: i64,
        limit: i64,
    ) -> Result<Vec<QueuePartition>, QueueError> {
        let limit = if limit <= 0 {
            PARTITION_PEEK_MAX
        } else {
            limit.min(ABSOLUTE_PARTITION_PEEK_MAX)
        };
        let index = match account {
            Some(account) => self.keys.account_partition_index(account),
            None => self.keys.global_partition_index(),
        };
        let mut connection = self.connection.clone();
        let reply: Value = keyed(
            &PARTITION_PEEK,
            &[index.clone(), self.keys.partition_item()],
        )
        .arg(until_ms)
        .arg(limit)
        .arg(u8::from(sequential))
        .invoke_async(&mut connection)
        .await?;
        let mut reply = array(reply, "partitionPeek")?.into_iter();
        let (Some(_count), Some(values), Some(ids)) = (reply.next(), reply.next(), reply.next())
        else {
            return Ok(Vec::new());
        };
        let (found, missing) = split(values, ids)?;
        // A pointer without its partition is stale: drop it (Go
        // `cleanupNilPartitionIn{Global,Account}`).
        for partition in missing {
            eprintln!("queue: removing pointer to missing partition {partition} from {index}");
            let _: i64 = redis::cmd("ZREM")
                .arg(&index)
                .arg(&partition)
                .query_async(&mut connection)
                .await?;
            if let Some(account) = account {
                self.cleanup_empty_account(account).await?;
            }
        }
        let mut partitions = Vec::with_capacity(found.len());
        for stored in found {
            let partition: QueuePartition = serde_json::from_str(&stored)
                .map_err(|error| QueueError::Invalid(format!("stored partition: {error}")))?;
            // Requeued for constraints: not to be picked up before then.
            if partition.force_at_ms <= until_ms {
                partitions.push(partition);
            }
        }
        if sequential {
            partitions.truncate(PARTITION_SELECTION_MAX);
        } else {
            partitions.shuffle(&mut rand::rng());
        }
        Ok(partitions)
    }

    /// Go `AccountPeek`.
    pub async fn account_peek(
        &self,
        sequential: bool,
        until_ms: i64,
        limit: i64,
    ) -> Result<Vec<String>, QueueError> {
        if limit > ACCOUNT_PEEK_MAX {
            return Err(QueueError::Invalid(
                "account peek exceeded the maximum limit of 30".into(),
            ));
        }
        let limit = if limit <= 0 { ACCOUNT_PEEK_MAX } else { limit };
        let mut connection = self.connection.clone();
        let mut accounts: Vec<String> = keyed(&ACCOUNT_PEEK, &[self.keys.global_account_index()])
            .arg(until_ms)
            .arg(limit)
            .arg(u8::from(sequential))
            .invoke_async(&mut connection)
            .await?;
        if sequential {
            accounts.truncate(PARTITION_SELECTION_MAX);
        } else {
            accounts.shuffle(&mut rand::rng());
        }
        Ok(accounts)
    }

    /// Go `cleanupEmptyAccount`: drops the account pointer if the account has
    /// no partitions. Reports whether it did.
    pub async fn cleanup_empty_account(&self, account: &str) -> Result<bool, QueueError> {
        if account == NIL_UUID {
            return Ok(false);
        }
        let names = [
            self.keys.global_account_index(),
            self.keys.account_partition_index(account),
        ];
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&CLEANUP_EMPTY_ACCOUNT, &names)
            .arg(account)
            .invoke_async(&mut connection)
            .await?;
        Ok(status == 1)
    }

    /// Go `PartitionLease`. Records the lease on `partition` and returns its ID.
    pub async fn partition_lease(
        &self,
        partition: &mut QueuePartition,
        duration: Duration,
        now_ms: i64,
    ) -> Result<String, QueueError> {
        let lease = new_lease(now_ms, duration);
        let expires_s = (now_ms + duration.as_millis() as i64).div_euclid(1000);
        let names = [
            self.keys.partition_item(),
            self.keys.global_partition_index(),
            self.keys.global_account_index(),
            self.keys.account_partition_index(partition.account()),
        ];
        let mut connection = self.connection.clone();
        let result: Vec<i64> = keyed(&PARTITION_LEASE, &names)
            .arg(partition.queue())
            .arg(&lease)
            .arg(now_ms)
            .arg(expires_s)
            .arg(partition.account())
            .invoke_async(&mut connection)
            .await?;
        match result.first() {
            Some(-1) => Err(QueueError::PartitionNotFound),
            Some(-2) => Err(QueueError::PartitionAlreadyLeased),
            Some(&last) => {
                partition.last = partition.last.max(last);
                partition.lease_id = Some(lease.clone());
                Ok(lease)
            }
            None => Err(QueueError::Invalid("empty partition lease reply".into())),
        }
    }

    /// Go `PartitionRequeue`: releases the partition lease and reschedules it
    /// for its earliest unleased item, or `at_ms`. `force` keeps it at `at_ms`.
    /// A partition with nothing queued or leased is removed, which is reported
    /// as `PartitionGarbageCollected`.
    pub async fn partition_requeue(
        &self,
        partition: &QueuePartition,
        at_ms: i64,
        force: bool,
    ) -> Result<(), QueueError> {
        let keys = &self.keys;
        let queue = partition.queue();
        let function = match partition.function_id.as_deref() {
            Some(function) if function != NIL_UUID => function,
            _ => "-",
        };
        let names = [
            keys.partition_item(),
            keys.global_partition_index(),
            keys.global_account_index(),
            keys.account_partition_index(partition.account()),
            keys.key(&format!("partition:meta:{queue}")),
            keys.key(&format!("fnMeta:{function}")),
            partition.ready_queue(keys),
            keys.scavenger_index(queue),
            keys.queue_item(),
            keys.shadow_partition_set(queue),
        ];
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&PARTITION_REQUEUE, &names)
            .arg(queue)
            .arg(at_ms)
            .arg(u8::from(force))
            .arg(partition.account())
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(()),
            1 => Err(QueueError::PartitionNotFound),
            2 | 3 => Err(QueueError::PartitionGarbageCollected),
            other => Err(unknown("requeueing partition", other)),
        }
    }

    /// Go `Peek` and `PeekRandom`: unleased items of a partition due by
    /// `until_ms`. Entries whose item is gone are removed.
    pub async fn peek(
        &self,
        partition: &QueuePartition,
        until_ms: i64,
        limit: i64,
        random: bool,
        now_ms: i64,
    ) -> Result<Vec<QueueItem>, QueueError> {
        let until = if until_ms > 0 {
            until_ms.to_string()
        } else {
            "+inf".into()
        };
        let names = [partition.ready_queue(&self.keys), self.keys.queue_item()];
        let mut connection = self.connection.clone();
        let reply: Value = keyed(&PEEK, &names)
            .arg("-inf")
            .arg(until)
            .arg(limit.clamp(1, ABSOLUTE_QUEUE_PEEK_MAX))
            .arg(u8::from(random))
            .invoke_async(&mut connection)
            .await?;
        let mut reply = array(reply, "peek")?.into_iter();
        let (Some(values), Some(ids)) = (reply.next(), reply.next()) else {
            return Ok(Vec::new());
        };
        let (found, missing) = split(values, ids)?;
        for item in missing {
            eprintln!(
                "queue: removing missing item {item} from partition {}",
                partition.queue()
            );
            self.remove_item(partition.queue(), &item).await?;
        }
        let mut items = Vec::with_capacity(found.len());
        for stored in found {
            let item = decode_item(&stored)?;
            if !item.is_leased(now_ms) {
                items.push(item);
            }
        }
        Ok(items)
    }

    /// Go `RoleLease`: claims or renews (with `existing`) a shard-wide role.
    pub async fn role_lease(
        &self,
        role: &str,
        duration: Duration,
        existing: Option<&str>,
        now_ms: i64,
    ) -> Result<String, QueueError> {
        if duration > ROLE_LEASE_MAX {
            return Err(QueueError::Invalid(
                "role lease duration exceeds the maximum of 20 seconds".into(),
            ));
        }
        let lease = new_lease(now_ms, duration);
        let names = [self.keys.key(&format!("queue:{role}"))];
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&CONFIG_LEASE, &names)
            .arg(now_ms)
            .arg(&lease)
            .arg(existing.unwrap_or(""))
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(lease),
            1 => Err(QueueError::RoleAlreadyLeased),
            other => Err(unknown("claiming role lease", other)),
        }
    }

    /// Go `Scavenge`: requeues items whose lease expired (their worker is
    /// gone), for up to `limit` partitions. Returns how many were requeued; a
    /// failure on one partition or item does not stop the others.
    pub async fn scavenge(&self, limit: i64, now_ms: i64) -> Result<usize, QueueError> {
        let mut connection = self.connection.clone();
        let index = self.keys.concurrency_index();
        let count: i64 = redis::cmd("ZCOUNT")
            .arg(&index)
            .arg("-inf")
            .arg(now_ms)
            .query_async(&mut connection)
            .await?;
        // Go `RandomScavengeOffset`.
        let offset = if count > limit {
            rand::rng().random_range(0..=count - limit)
        } else {
            0
        };
        let partitions: Vec<String> = redis::cmd("ZRANGE")
            .arg(&index)
            .arg("-inf")
            .arg(now_ms)
            .arg("BYSCORE")
            .arg("LIMIT")
            .arg(offset)
            .arg(limit)
            .query_async(&mut connection)
            .await?;
        let mut requeued = 0;
        let mut failure = None;
        for partition in partitions {
            if let Err(error) = self
                .scavenge_partition(&partition, now_ms, &mut requeued)
                .await
            {
                eprintln!("queue: could not scavenge partition {partition}: {error}");
                failure = Some(error);
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(requeued),
        }
    }

    async fn scavenge_partition(
        &self,
        partition: &str,
        now_ms: i64,
        requeued: &mut usize,
    ) -> Result<(), QueueError> {
        let mut connection = self.connection.clone();
        let leased = self.keys.scavenger_index(partition);
        let ids: Vec<String> = redis::cmd("ZRANGE")
            .arg(&leased)
            .arg("-inf")
            .arg(now_ms)
            .arg("BYSCORE")
            .arg("LIMIT")
            .arg(0)
            .arg(SCAVENGE_PEEK_SIZE)
            .query_async(&mut connection)
            .await?;
        let mut failure = None;
        if !ids.is_empty() {
            let items: Vec<Option<String>> = redis::cmd("HMGET")
                .arg(self.keys.queue_item())
                .arg(&ids)
                .query_async(&mut connection)
                .await?;
            for (id, stored) in ids.iter().zip(items) {
                let Some(stored) = stored else {
                    eprintln!("queue: missing item {id} in {leased}");
                    let _: i64 = redis::cmd("ZREM")
                        .arg(&leased)
                        .arg(id)
                        .query_async(&mut connection)
                        .await?;
                    continue;
                };
                let result = match decode_item(&stored) {
                    Ok(mut item) => {
                        item.scavenge_count += 1;
                        self.requeue(item, now_ms, now_ms).await.map(drop)
                    }
                    Err(error) => Err(error),
                };
                match result {
                    Ok(()) => *requeued += 1,
                    Err(error) => failure = Some(error),
                }
            }
        }
        if (ids.len() as i64) < SCAVENGE_PEEK_SIZE {
            let names = [self.keys.concurrency_index(), leased];
            let _: i64 = keyed(&DROP_POINTER_IF_EMPTY, &names)
                .arg(partition)
                .invoke_async(&mut connection)
                .await?;
        }
        failure.map_or(Ok(()), Err)
    }
}

/// A queue item as stored; Go re-sets the job ID, which is never stored.
pub(crate) fn decode_item(stored: &str) -> Result<QueueItem, QueueError> {
    let invalid = |error| QueueError::Invalid(format!("stored queue item: {error}"));
    let mut item: QueueItem = serde_json::from_str(stored).map_err(invalid)?;
    item.data.normalize_payload().map_err(invalid)?;
    item.data.job_id = Some(item.id.clone());
    Ok(item)
}
