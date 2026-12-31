//! Prepared Valkey delivery for authenticated generated-event receipts.
//!
//! This module applies the WaitForEvent effects after PostgreSQL ownership has
//! been checked and its row locks released. Lease acknowledgement remains a
//! separate caller-owned operation so replay can safely recover a lost reply.

#![allow(dead_code)] // Compiled as the production delivery boundary before service wiring.

use super::{
    multiple_children_delivery::AuthenticatedMultipleChildrenDelivery,
    no_match_delivery::AuthenticatedNoMatchDelivery,
    single_child_delivery::AuthenticatedSingleChildDelivery,
};
use crate::executor::{Executor, OwnedWaitForEventRun};
use native_step_state::{pause_store::Pause, schedule::ScheduleSource};
use redis::aio::ConnectionLike;
use sqlx::{Acquire, Row, postgres::PgPool};
use std::collections::HashMap;
use ulid::Ulid;

mod sealed {
    pub trait Sealed {}

    impl Sealed for super::AuthenticatedNoMatchDelivery {}
    impl Sealed for super::AuthenticatedSingleChildDelivery {}
    impl Sealed for super::AuthenticatedMultipleChildrenDelivery {}
}

/// The authenticated event fields shared by the three supported receipt
/// families. The private supertrait prevents additional implementations from
/// widening the input set beyond those authenticated types.
pub(crate) trait AuthenticatedDeliveryView: sealed::Sealed {
    fn account_id(&self) -> &str;
    fn workspace_id(&self) -> &str;
    fn event(&self) -> &serde_json::Value;
    fn event_internal_id(&self) -> &str;
    fn event_external_id(&self) -> &str;
    fn event_row_id(&self) -> i64;
    fn event_ts_ms(&self) -> i64;
}

macro_rules! impl_delivery_view {
    ($delivery:ty) => {
        impl AuthenticatedDeliveryView for $delivery {
            fn account_id(&self) -> &str {
                <$delivery>::account_id(self)
            }

            fn workspace_id(&self) -> &str {
                <$delivery>::workspace_id(self)
            }

            fn event(&self) -> &serde_json::Value {
                <$delivery>::event(self)
            }

            fn event_internal_id(&self) -> &str {
                <$delivery>::event_internal_id(self)
            }

            fn event_external_id(&self) -> &str {
                <$delivery>::event_external_id(self)
            }

            fn event_row_id(&self) -> i64 {
                <$delivery>::event_row_id(self)
            }

            fn event_ts_ms(&self) -> i64 {
                <$delivery>::event_ts_ms(self)
            }
        }
    };
}

impl_delivery_view!(AuthenticatedNoMatchDelivery);
impl_delivery_view!(AuthenticatedSingleChildDelivery);
impl_delivery_view!(AuthenticatedMultipleChildrenDelivery);

pub(crate) struct DirectTarget {
    run_id: String,
    run_bytes: [u8; 16],
    function_id: String,
    account_id: String,
    workspace_id: String,
    outbox_id: i64,
    pause_step_id: String,
}

impl DirectTarget {
    pub(crate) fn run_id(&self) -> &str {
        &self.run_id
    }

    pub(crate) fn run_bytes(&self) -> &[u8; 16] {
        &self.run_bytes
    }

    pub(crate) fn function_id(&self) -> &str {
        &self.function_id
    }

    pub(crate) fn account_id(&self) -> &str {
        &self.account_id
    }

    pub(crate) fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    pub(crate) fn outbox_id(&self) -> i64 {
        self.outbox_id
    }

    pub(crate) fn pause_step_id(&self) -> &str {
        &self.pause_step_id
    }
}

#[derive(Default)]
struct OwnedTargets {
    runs: HashMap<String, (String, String)>,
    wait_for_event_steps: HashMap<String, OwnedWaitForEventRun>,
    direct_targets: Vec<DirectTarget>,
}

pub(crate) struct PreparedDelivery<T> {
    delivery: T,
    received_at_ms: i64,
    targets: OwnedTargets,
}

impl<T> PreparedDelivery<T> {
    pub(crate) fn delivery(&self) -> &T {
        &self.delivery
    }

    pub(crate) fn direct_targets(&self) -> &[DirectTarget] {
        &self.targets.direct_targets
    }

    pub(crate) fn received_at_ms(&self) -> i64 {
        self.received_at_ms
    }
}

/// Resolves exact direct-owned WaitForEvent pauses for an authenticated event
/// and commits the read-only validation transaction before returning.
pub(crate) async fn prepare_authenticated_delivery<T: AuthenticatedDeliveryView>(
    pool: &PgPool,
    delivery: T,
) -> Result<PreparedDelivery<T>, String> {
    let (targets, received_at_ms) = resolve_direct_owned_runs(pool, &delivery).await?;
    Ok(PreparedDelivery {
        delivery,
        received_at_ms,
        targets,
    })
}

async fn resolve_direct_owned_runs<T: AuthenticatedDeliveryView>(
    pool: &PgPool,
    delivery: &T,
) -> Result<(OwnedTargets, i64), String> {
    let event_name = delivery
        .event()
        .get("name")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "authenticated generated event has no name".to_owned())?;
    let event_internal_id = Ulid::from_string(delivery.event_internal_id())
        .map_err(|_| "authenticated generated event has an invalid internal ID".to_owned())?
        .to_bytes();
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| format!("could not acquire direct ownership connection: {error}"))?;
    let mut transaction = connection
        .begin()
        .await
        .map_err(|error| format!("could not begin direct ownership lookup: {error}"))?;

    // Event timestamps describe the payload. Pause-creation eligibility uses
    // the durable timestamp at which this authenticated row was received.
    let received_at_ms = sqlx::query_scalar::<_, i64>(
        "SELECT ROUND(EXTRACT(EPOCH FROM e.received_at) * 1000)::BIGINT
         FROM events e
         WHERE e.rust_row_id=$1 AND e.account_id=$2 AND e.workspace_id=$3
           AND e.internal_id=$4 AND e.event_id=$5 AND e.event_name=$6
           AND ROUND(EXTRACT(EPOCH FROM e.event_ts) * 1000)::BIGINT=$7",
    )
    .bind(delivery.event_row_id())
    .bind(delivery.account_id())
    .bind(delivery.workspace_id())
    .bind(event_internal_id.as_slice())
    .bind(delivery.event_external_id())
    .bind(event_name)
    .bind(delivery.event_ts_ms())
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| format!("could not load authenticated event receipt time: {error}"))?
    .ok_or_else(|| {
        "authenticated generated event receipt no longer matches its event row".to_owned()
    })?;

    // This first read only discovers identities. In particular it must not
    // hold pause locks while a terminal writer is waiting on run status.
    let mut candidates: Vec<(String, String)> = sqlx::query_as(
        "SELECT BTRIM(p.run_id),p.step_id
         FROM native_pauses p
         JOIN native_run_owners ro ON ro.run_id=p.run_id AND ro.owner='direct'
         JOIN native_outbox o ON o.id=ro.outbox_id
         WHERE p.account_id=$1 AND p.workspace_id=$2 AND p.event_name=$3
           AND p.state='pending' AND p.opcode='WaitForEvent' AND NOT p.cancel
           AND p.signal_id IS NULL AND o.kind='schedule_run'
           AND o.account_id=$1 AND o.workspace_id=$2
           AND o.dedupe_key='schedule:' || p.run_id",
    )
    .bind(delivery.account_id())
    .bind(delivery.workspace_id())
    .bind(event_name)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| format!("could not load direct-owned event wait candidates: {error}"))?;
    candidates.sort_unstable();
    candidates.dedup();

    let mut targets = OwnedTargets::default();
    for (run_id, pause_step_id) in candidates {
        let Ok(run_ulid) = Ulid::from_string(&run_id) else {
            continue;
        };
        let run_bytes = run_ulid.to_bytes();

        // Lock the immutable direct source and owner before status, matching
        // the order used by terminal transitions that later inspect pauses.
        let source_row = sqlx::query(
            "SELECT ro.run_id AS owner_run_id,ro.outbox_id,
                    o.account_id AS source_account_id,o.workspace_id AS source_workspace_id,
                    o.kind,o.dedupe_key,o.payload
             FROM native_run_owners ro
             JOIN native_outbox o ON o.id=ro.outbox_id
             WHERE ro.run_id=$1 AND ro.owner='direct'
               AND o.kind='schedule_run' AND o.account_id=$2 AND o.workspace_id=$3
               AND o.dedupe_key='schedule:' || ro.run_id
             FOR SHARE OF ro,o",
        )
        .bind(&run_id)
        .bind(delivery.account_id())
        .bind(delivery.workspace_id())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| format!("could not verify direct-owned event source: {error}"))?;
        let Some(source_row) = source_row else {
            continue;
        };
        let owner_run_id: String = source_row
            .try_get("owner_run_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let outbox_id: i64 = source_row
            .try_get("outbox_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let source_account: String = source_row
            .try_get::<String, _>("source_account_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let source_workspace: String = source_row
            .try_get::<String, _>("source_workspace_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let source_kind: String = source_row
            .try_get("kind")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let dedupe_key: String = source_row
            .try_get("dedupe_key")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let source_payload: String = source_row
            .try_get("payload")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let Ok(source) = ScheduleSource::from_bytes(source_payload.as_bytes()) else {
            continue;
        };
        let source_identity = source.identity();
        if owner_run_id != run_id
            || source_account != delivery.account_id()
            || source_workspace != delivery.workspace_id()
            || dedupe_key != format!("schedule:{run_id}")
            || source_kind != "schedule_run"
            || source_identity.run_id != run_id
            || source_identity.account_id != delivery.account_id()
            || source_identity.env_id != delivery.workspace_id()
        {
            continue;
        }

        // Status is locked before the exact pause row. A terminal transition
        // can therefore finish without a pause/status lock cycle.
        let status = sqlx::query(
            "SELECT n.function_id AS status_function_id,n.status,n.blocked_reason,
                    n.event_internal_id,fr.function_id AS run_function_id,
                    fr.workspace_id::text AS run_workspace_id,fr.event_id,f.app_id
             FROM native_run_status n
             JOIN function_runs fr ON fr.run_id=n.run_id
             JOIN functions f ON f.id=n.function_id
             WHERE n.run_id=$1
               AND NOT EXISTS (
                   SELECT 1 FROM native_finalizations t WHERE t.run_id=n.run_id
               )
               AND NOT EXISTS (
                   SELECT 1 FROM function_finishes ff WHERE ff.run_id=n.run_id
               )
             FOR SHARE OF n,fr,f",
        )
        .bind(run_bytes.as_slice())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| format!("could not verify direct-owned run: {error}"))?;
        let Some(status) = status else {
            continue;
        };
        let status_function: String = status
            .try_get("status_function_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let run_function: String = status
            .try_get("run_function_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let run_workspace: Option<String> = status
            .try_get("run_workspace_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let function_app: Option<String> = status
            .try_get("app_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let run_status: String = status
            .try_get("status")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let blocked_reason: Option<String> = status
            .try_get("blocked_reason")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let status_event: Vec<u8> = status
            .try_get("event_internal_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let function_run_event: Vec<u8> = status
            .try_get("event_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        if status_function != source_identity.function_id
            || run_function != source_identity.function_id
            || run_workspace.as_deref() != Some(delivery.workspace_id())
            || function_app.as_deref() != Some(source_identity.app_id.as_str())
            || !matches!(run_status.as_str(), "queued" | "running")
            || blocked_reason.is_some()
            || status_event != function_run_event
        {
            continue;
        }

        let pause = sqlx::query(
            "SELECT run_id,step_id,function_id,account_id,workspace_id,event_name,
                    state,opcode,cancel,signal_id,expires_at_ms
             FROM native_pauses WHERE run_id=$1 AND step_id=$2
             FOR SHARE",
        )
        .bind(&run_id)
        .bind(&pause_step_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| format!("could not lock exact direct-owned event wait: {error}"))?;
        let Some(pause) = pause else {
            continue;
        };
        let pause_run_id: String = pause
            .try_get::<String, _>("run_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let locked_step_id: String = pause
            .try_get("step_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let function_id: String = pause
            .try_get("function_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let pause_account: String = pause
            .try_get::<String, _>("account_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let pause_workspace: String = pause
            .try_get::<String, _>("workspace_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let pause_event_name: Option<String> = pause
            .try_get("event_name")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let pause_state: String = pause
            .try_get("state")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let pause_opcode: String = pause
            .try_get("opcode")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let pause_cancel: bool = pause
            .try_get("cancel")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let signal_id: Option<String> = pause
            .try_get("signal_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let pause_expires_ms: i64 = pause
            .try_get("expires_at_ms")
            .map_err(|error: sqlx::Error| error.to_string())?;
        if pause_run_id != run_id
            || locked_step_id != pause_step_id
            || function_id != source_identity.function_id
            || pause_account != delivery.account_id()
            || pause_workspace != delivery.workspace_id()
            || pause_event_name.as_deref() != Some(event_name)
            || pause_state != "pending"
            || pause_opcode != "WaitForEvent"
            || pause_cancel
            || signal_id.is_some()
        {
            continue;
        }

        targets.runs.insert(
            run_id.clone(),
            (delivery.account_id().to_owned(), function_id.clone()),
        );
        let exact_run = targets
            .wait_for_event_steps
            .entry(run_id.clone())
            .or_insert_with(|| {
                OwnedWaitForEventRun::new(
                    delivery.account_id().to_owned(),
                    function_id.clone(),
                    delivery.workspace_id().to_owned(),
                )
            });
        if !exact_run.identity_matches(delivery.account_id(), &function_id, delivery.workspace_id())
        {
            return Err(format!(
                "direct-owned WaitForEvent targets disagree on run identity: {run_id}"
            ));
        }
        exact_run.add_step_expiry(pause_step_id.clone(), pause_expires_ms);
        targets.direct_targets.push(DirectTarget {
            run_id,
            run_bytes,
            function_id,
            account_id: delivery.account_id().to_owned(),
            workspace_id: delivery.workspace_id().to_owned(),
            outbox_id,
            pause_step_id,
        });
    }
    transaction
        .commit()
        .await
        .map_err(|error| format!("could not release direct ownership locks: {error}"))?;
    Ok((targets, received_at_ms))
}

/// Applies the authenticated event to the prepared direct-owned runs and
/// returns pauses that the caller may later use for trace projection/cleanup.
/// PostgreSQL locks are already released and no receipt acknowledgement occurs
/// in this function.
pub(crate) async fn apply_prepared_delivery<C, T, F>(
    executor: &Executor<C>,
    prepared: &PreparedDelivery<T>,
    processing_clock: F,
) -> Result<Vec<Pause>, String>
where
    C: ConnectionLike + Clone + Send + Sync,
    T: AuthenticatedDeliveryView,
    F: FnOnce() -> i64,
{
    let processing_now_ms = processing_clock();
    executor
        .handle_event_for_owned_wait_for_event_steps(
            prepared.delivery.workspace_id(),
            prepared.delivery.event(),
            prepared.delivery.event_internal_id(),
            prepared.received_at_ms,
            processing_now_ms,
            &prepared.targets.wait_for_event_steps,
        )
        .await
        .map_err(|error| format!("could not apply authenticated event to Valkey: {error:?}"))
}
