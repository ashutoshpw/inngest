//! Storage invariants only. Neither an index nor this validator proves a native effect.
use sqlx::{Sqlite, Transaction};

pub(crate) async fn validate_storage(tx: &mut Transaction<'_, Sqlite>) -> Result<(), String> {
    let invalid: i64 = sqlx::query_scalar(
        // The migration views on both sides of association validation are
        // compound queries. Materialize them once so the per-receipt
        // bidirectional comparison does not repeatedly rescan the view.
        "WITH terminal_v1_receipts AS MATERIALIZED (
           SELECT f.run_id FROM native_finalizations f
           JOIN native_terminal_anchors a ON a.run_id=f.run_id
           WHERE a.legacy_unknown=0 AND a.sealed=1 AND json_extract(f.payload,'$.v')=1
         ), terminal_expected_links AS MATERIALIZED (
           SELECT e.receipt_run_id,e.kind,e.role,e.target_rowid,e.target_json
           FROM native_terminal_expected_links e
           JOIN terminal_v1_receipts d ON d.run_id=e.receipt_run_id
         ), terminal_actual_links AS MATERIALIZED (
           SELECT l.receipt_run_id,l.kind,l.role,l.target_rowid,
             CASE WHEN l.target_id IS NULL THEN NULL ELSE
               (SELECT json_group_array((instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+1,1))-1)*16+
                                        instr('0123456789ABCDEF',substr(hex(l.target_id),2*key+2,1))-1)
                FROM json_each('[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]'))
             END target_json
           FROM native_terminal_links l
           JOIN terminal_v1_receipts d ON d.run_id=l.receipt_run_id
         )
         SELECT EXISTS(
          SELECT 1 FROM native_finalizations r WHERE NOT EXISTS(
            SELECT 1 FROM native_terminal_anchors a WHERE a.run_id IS r.run_id AND a.receipt_rowid=r.rowid)
          UNION ALL SELECT 1 FROM native_terminal_anchors a WHERE NOT EXISTS(
            SELECT 1 FROM native_finalizations r WHERE r.run_id IS a.run_id AND r.rowid=a.receipt_rowid)
          UNION ALL SELECT 1 FROM native_terminal_anchors WHERE legacy_unknown=0 AND sealed=0
          UNION ALL SELECT 1 FROM native_terminal_physical_rows p WHERE NOT EXISTS(
            SELECT 1 FROM native_terminal_inventory i WHERE i.kind=p.kind AND i.target_rowid=p.target_rowid)
          UNION ALL SELECT 1 FROM native_terminal_inventory i WHERE NOT EXISTS(
            SELECT 1 FROM native_terminal_physical_rows p WHERE p.kind=i.kind AND p.target_rowid=i.target_rowid)
          UNION ALL SELECT 1 FROM native_terminal_links l WHERE NOT (
            (kind='source' AND typeof(target_rowid)='integer' AND target_rowid>0 AND target_id IS NULL)
            OR (kind='status' AND target_rowid IS NULL AND typeof(target_id)='blob' AND length(target_id)=16)
            OR (kind IN ('run','event','finish') AND typeof(target_rowid)='integer' AND typeof(target_id)='blob' AND length(target_id)=16))
          UNION ALL SELECT 1 FROM terminal_v1_receipts d WHERE
            EXISTS(SELECT 1 FROM terminal_expected_links e
              WHERE e.receipt_run_id=d.run_id AND NOT EXISTS(
                SELECT 1 FROM terminal_actual_links l
                WHERE l.receipt_run_id=e.receipt_run_id AND l.kind=e.kind AND l.role=e.role
                  AND l.target_rowid IS e.target_rowid AND l.target_json IS e.target_json))
            OR EXISTS(SELECT 1 FROM terminal_actual_links l
              WHERE l.receipt_run_id=d.run_id AND NOT EXISTS(
                SELECT 1 FROM terminal_expected_links e
                WHERE e.receipt_run_id=l.receipt_run_id AND e.kind=l.kind AND e.role=l.role
                  AND e.target_rowid IS l.target_rowid AND e.target_json IS l.target_json))
          UNION ALL SELECT 1 FROM native_terminal_documents d
            JOIN native_terminal_anchors a ON a.run_id=d.run_id
            WHERE a.legacy_unknown=0 AND a.sealed=1 AND NOT EXISTS(
              SELECT 1 FROM native_terminal_links l JOIN native_run_status n ON n.run_id IS l.target_id
              WHERE l.receipt_run_id=d.run_id AND l.kind='status' AND l.role='parent'
                AND n.status IS lower(json_extract(d.payload,'$.status')))
          UNION ALL SELECT 1 FROM native_terminal_documents d
            JOIN native_terminal_anchors a ON a.run_id=d.run_id
            WHERE a.legacy_unknown=0 AND a.sealed=1 AND NOT EXISTS(
              SELECT 1 FROM native_outbox o WHERE o.id=json_extract(d.payload,'$.source.authority.outbox_id')
              AND o.kind='schedule_run' AND o.payload IS json_extract(d.payload,'$.source.source_payload')
              AND o.prepared_sha256 IS json_extract(d.payload,'$.source.schedule_sha256'))
          UNION ALL SELECT 1 FROM native_terminal_matches m
            JOIN native_terminal_anchors a ON a.run_id=m.run_id
            WHERE a.legacy_unknown=0 AND a.sealed=1 AND json_extract(m.item,'$.disposition.kind')='scheduled'
              AND NOT EXISTS(SELECT 1 FROM native_outbox o WHERE o.id=json_extract(m.item,'$.disposition.outbox.id')
                AND o.account_id IS json_extract(m.item,'$.disposition.outbox.account_id')
                AND o.workspace_id IS json_extract(m.item,'$.disposition.outbox.workspace_id')
                AND o.dedupe_key IS json_extract(m.item,'$.disposition.outbox.dedupe_key')
                AND o.kind IS json_extract(m.item,'$.disposition.outbox.kind')
                AND o.payload IS json_extract(m.item,'$.disposition.source_payload'))
          UNION ALL SELECT 1 FROM native_terminal_matches m
            JOIN native_terminal_anchors a ON a.run_id=m.run_id
            WHERE a.legacy_unknown=0 AND a.sealed=1
              AND json_extract(m.item,'$.disposition.kind') IN ('batch_scheduled','batch_started_and_held')
              AND json_type(m.item,'$.disposition.scheduled')='object'
              AND NOT EXISTS(SELECT 1 FROM native_outbox o
                WHERE o.id=json_extract(m.item,'$.disposition.scheduled.outbox.id')
                  AND o.account_id IS json_extract(m.item,'$.disposition.scheduled.outbox.account_id')
                  AND o.workspace_id IS json_extract(m.item,'$.disposition.scheduled.outbox.workspace_id')
                  AND o.dedupe_key IS json_extract(m.item,'$.disposition.scheduled.outbox.dedupe_key')
                  AND o.kind IS json_extract(m.item,'$.disposition.scheduled.outbox.kind')
                  AND o.payload IS json_extract(m.item,'$.disposition.scheduled.source_payload')
                  AND o.payload IS json_extract(m.item,'$.disposition.scheduled.outbox.payload'))
          UNION ALL SELECT 1 FROM native_terminal_snapshots s
            JOIN native_terminal_anchors a ON a.run_id=s.run_id
            JOIN native_finalizations f ON f.run_id=s.run_id
            WHERE a.legacy_unknown=0 AND a.sealed=1 AND json_extract(f.payload,'$.v')=1
              AND s.kind='run' AND NOT EXISTS(
              SELECT 1 FROM native_terminal_links st JOIN native_run_status n ON n.run_id IS st.target_id
              JOIN native_terminal_links ev ON ev.receipt_run_id=s.run_id AND ev.kind='event' AND ev.target_id IS n.event_internal_id
              WHERE st.receipt_run_id=s.run_id AND st.kind='status' AND st.role=s.role
                AND n.function_id IS json_extract(s.snapshot,'$.function_id')
                AND ev.role=CASE WHEN s.role='parent' THEN 'parent' ELSE 'generated:'||(
                  SELECT json_extract(m.item,'$.generated_index') FROM native_terminal_matches m WHERE m.run_id=s.run_id AND m.role=s.role) END)
          UNION ALL SELECT 1 FROM native_terminal_invalid_snapshots s
            WHERE s.run_id IN (SELECT run_id FROM terminal_v1_receipts)
              AND NOT (s.kind='run' AND EXISTS(
              SELECT 1 FROM native_terminal_skipped d WHERE d.receipt_run_id=s.run_id AND d.role=s.role))
          UNION ALL SELECT 1 FROM native_terminal_links l WHERE kind='finish'
            AND (SELECT count(*) FROM function_finishes WHERE run_id IS l.target_id)<>1
          UNION ALL SELECT 1 FROM native_terminal_links l WHERE kind='run'
            AND (SELECT count(*) FROM function_runs WHERE run_id IS l.target_id)<>
              CASE WHEN EXISTS(SELECT 1 FROM native_terminal_skipped d
                WHERE d.receipt_run_id=l.receipt_run_id AND d.role=l.role) THEN 0 ELSE 1 END
          UNION ALL SELECT 1 FROM native_terminal_links l WHERE
            (kind='source' AND NOT EXISTS(SELECT 1 FROM native_outbox WHERE id=l.target_rowid))
            OR (kind='status' AND NOT EXISTS(SELECT 1 FROM native_run_status WHERE run_id IS l.target_id))
          UNION ALL SELECT 1 FROM native_terminal_skipped d WHERE
            EXISTS(SELECT 1 FROM function_runs WHERE rowid=d.run_rowid)
            OR NOT EXISTS(SELECT 1 FROM native_terminal_links l
              JOIN native_terminal_links st ON st.receipt_run_id=l.receipt_run_id AND st.role=l.role AND st.kind='status'
              JOIN native_run_status n ON n.run_id IS st.target_id
              JOIN native_terminal_links so ON so.receipt_run_id=l.receipt_run_id AND so.role=l.role AND so.kind='source'
              JOIN native_outbox o ON o.id=so.target_rowid
              WHERE l.receipt_run_id=d.receipt_run_id AND l.role=d.role AND l.role<>'parent' AND l.kind='run'
              AND l.target_rowid=d.run_rowid AND n.status='skipped' AND o.outcome='skipped' AND o.completed_at IS NOT NULL
              AND NOT EXISTS(SELECT 1 FROM function_finishes WHERE run_id IS l.target_id))
        )",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|_| "could not validate terminal retention storage".to_owned())?;
    if invalid != 0 {
        return Err(
            "incomplete terminal retention storage; explicit offline repair is required".to_owned(),
        );
    }
    let has_v2: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='view' AND name='native_terminal_evidence_v2_invalid')",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|_| "could not inspect compact terminal evidence storage".to_owned())?;
    if has_v2 != 0 {
        let invalid_v2: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
               SELECT 1 FROM native_terminal_evidence_v2_invalid
               UNION ALL SELECT 1 FROM native_terminal_evidence_v2 e WHERE NOT EXISTS(
                 SELECT 1 FROM native_finalizations d JOIN native_terminal_anchors a
                   ON a.run_id=d.run_id AND a.receipt_rowid=d.rowid
                 WHERE d.run_id=e.run_id AND json_valid(d.payload)
                   AND json_extract(d.payload,'$.v')=2 AND d.match_evidence IS NULL
                   AND a.legacy_unknown=0 AND a.sealed=1))",
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(|_| "could not validate compact terminal evidence storage".to_owned())?;
        if invalid_v2 != 0 {
            return Err(
                "incomplete compact terminal evidence storage; explicit offline repair is required"
                    .to_owned(),
            );
        }
    }
    Ok(())
}

/// Validate the receipt a transaction just projected without rescanning every
/// earlier terminal. `receipt_in` checks the payload and snapshots; this closes
/// the run-local anchor, link, skipped-disposition, and physical-inventory
/// invariants before the writer commits.
pub(crate) async fn validate_receipt_storage(
    tx: &mut Transaction<'_, Sqlite>,
    run_id: &[u8; 16],
) -> Result<(), String> {
    let invalid: Option<String> = sqlx::query_scalar(
        "SELECT reason FROM (
          SELECT 'anchor_receipt' reason FROM native_finalizations r
          LEFT JOIN native_terminal_anchors a
            ON a.run_id = r.run_id AND a.receipt_rowid = r.rowid
          WHERE r.run_id = ?
            AND (a.run_id IS NULL OR a.legacy_unknown <> 0 OR a.sealed <> 1)
          UNION ALL SELECT 'anchor_orphan' FROM native_terminal_anchors a
            WHERE a.run_id = ? AND NOT EXISTS(
              SELECT 1 FROM native_finalizations r
              WHERE r.run_id = a.run_id AND r.rowid = a.receipt_rowid)
          UNION ALL SELECT 'link_shape' FROM native_terminal_links l
            WHERE l.receipt_run_id = ? AND NOT (
              (l.kind = 'source' AND typeof(l.target_rowid) = 'integer'
                AND l.target_rowid > 0 AND l.target_id IS NULL)
              OR (l.kind = 'status' AND l.target_rowid IS NULL
                AND typeof(l.target_id) = 'blob' AND length(l.target_id) = 16)
              OR (l.kind IN ('run','event','finish')
                AND typeof(l.target_rowid) = 'integer'
                AND typeof(l.target_id) = 'blob' AND length(l.target_id) = 16))
          UNION ALL SELECT 'link_binding' FROM native_terminal_invalid_associations x
            JOIN native_finalizations f ON f.run_id=x.run_id
            WHERE x.run_id = ? AND json_extract(f.payload,'$.v')=1
          UNION ALL SELECT 'snapshot_binding' FROM native_terminal_invalid_snapshots s
            JOIN native_finalizations f ON f.run_id=s.run_id
            WHERE s.run_id = ? AND json_extract(f.payload,'$.v')=1
          UNION ALL SELECT 'link_physical_row' FROM native_terminal_links l
            WHERE l.receipt_run_id = ? AND l.target_rowid IS NOT NULL
              AND NOT EXISTS(
                SELECT 1 FROM native_terminal_physical_rows p
                WHERE p.kind = l.kind AND p.target_rowid = l.target_rowid)
          UNION ALL SELECT 'status_physical_row' FROM native_terminal_links l
            WHERE l.receipt_run_id = ? AND l.kind = 'status'
              AND NOT EXISTS(
                SELECT 1 FROM native_run_status n WHERE n.run_id IS l.target_id)
          UNION ALL SELECT 'inventory_physical_row' FROM native_terminal_links l
            WHERE l.receipt_run_id = ? AND l.target_rowid IS NOT NULL
              AND NOT EXISTS(
                SELECT 1 FROM native_terminal_inventory i
                JOIN native_terminal_physical_rows p
                  ON p.kind = i.kind AND p.target_rowid = i.target_rowid
                WHERE i.kind = l.kind AND i.target_rowid = l.target_rowid)
          UNION ALL SELECT 'status_inventory' FROM native_terminal_links l
            JOIN native_run_status n ON n.run_id IS l.target_id
            WHERE l.receipt_run_id = ? AND l.kind = 'status'
              AND NOT EXISTS(
                SELECT 1 FROM native_terminal_inventory i
                WHERE i.kind = 'status' AND i.target_rowid = n.rowid)
          UNION ALL SELECT 'unexpected_skipped' FROM native_terminal_skipped d
            WHERE d.receipt_run_id = ? AND NOT EXISTS(
              SELECT 1 FROM native_terminal_matches m
              WHERE m.run_id = d.receipt_run_id AND m.role = d.role
                AND json_extract(m.item, '$.disposition.kind') = 'skipped')
          UNION ALL SELECT 'batch_outbox' FROM native_terminal_matches m
            WHERE m.run_id = ?
              AND json_extract(m.item,'$.disposition.kind') IN ('batch_scheduled','batch_started_and_held')
              AND json_type(m.item,'$.disposition.scheduled')='object'
              AND NOT EXISTS(SELECT 1 FROM native_outbox o
                WHERE o.id=json_extract(m.item,'$.disposition.scheduled.outbox.id')
                  AND o.account_id IS json_extract(m.item,'$.disposition.scheduled.outbox.account_id')
                  AND o.workspace_id IS json_extract(m.item,'$.disposition.scheduled.outbox.workspace_id')
                  AND o.dedupe_key IS json_extract(m.item,'$.disposition.scheduled.outbox.dedupe_key')
                  AND o.kind IS json_extract(m.item,'$.disposition.scheduled.outbox.kind')
                  AND o.payload IS json_extract(m.item,'$.disposition.scheduled.source_payload')
                  AND o.payload IS json_extract(m.item,'$.disposition.scheduled.outbox.payload'))
        ) LIMIT 1",
    )
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .bind(run_id.as_slice())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| format!("could not validate terminal receipt storage: {error}"))?;
    if let Some(reason) = invalid {
        return Err(format!(
            "incomplete terminal receipt storage ({reason}); transaction must roll back"
        ));
    }
    let has_v2: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='view' AND name='native_terminal_evidence_v2_invalid')",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| format!("could not inspect compact terminal evidence storage: {error}"))?;
    if has_v2 != 0 {
        let invalid_v2: Option<String> = sqlx::query_scalar(
            "SELECT reason FROM (
               SELECT 'v2_manifest' reason FROM native_terminal_evidence_v2_invalid WHERE run_id=?
               UNION ALL SELECT 'v2_orphan' FROM native_terminal_evidence_v2 e
                 WHERE e.run_id=? AND NOT EXISTS(
                   SELECT 1 FROM native_finalizations d WHERE d.run_id=e.run_id
                     AND json_valid(d.payload) AND json_extract(d.payload,'$.v')=2
                     AND d.match_evidence IS NULL)
               UNION ALL SELECT 'v2_required' FROM native_finalizations d
                 WHERE d.run_id=? AND json_valid(d.payload)
                   AND json_extract(d.payload,'$.v')=2
                   AND NOT EXISTS(SELECT 1 FROM native_terminal_evidence_v2 e WHERE e.run_id=d.run_id)
               UNION ALL SELECT 'v1_v2_mixed' FROM native_finalizations d
                 WHERE d.run_id=? AND d.match_evidence IS NOT NULL
                   AND EXISTS(SELECT 1 FROM native_terminal_evidence_v2 e WHERE e.run_id=d.run_id)
             ) LIMIT 1",
        )
        .bind(run_id.as_slice())
        .bind(run_id.as_slice())
        .bind(run_id.as_slice())
        .bind(run_id.as_slice())
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| format!("could not validate compact terminal evidence: {error}"))?;
        if let Some(reason) = invalid_v2 {
            return Err(format!(
                "incomplete terminal receipt storage ({reason}); transaction must roll back"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use sqlx::{
        Connection, SqliteConnection, SqlitePool,
        sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    };
    use tempfile::TempDir;

    const FIVE: &str = include_str!("../native_migrations/000005_terminal_retention.sql");
    const RUN: &str = "x'01010101010101010101010101010101'";
    const EVENT: &str = "x'02020202020202020202020202020202'";
    const CHILD: &str = "x'03030303030303030303030303030303'";
    const GENERATED: &str = "x'04040404040404040404040404040404'";

    async fn exec(c: &mut SqliteConnection, sql: &str) {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
            .execute(c)
            .await
            .unwrap();
    }
    async fn db(five: bool, foreign: bool, recursive: bool) -> (TempDir, SqlitePool) {
        let dir = tempfile::tempdir().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(dir.path().join("terminal.sqlite"))
                    .create_if_missing(true)
                    .foreign_keys(foreign)
                    .pragma("recursive_triggers", if recursive { "ON" } else { "OFF" }),
            )
            .await
            .unwrap();
        let mut c = pool.acquire().await.unwrap();
        for source in [
            include_str!("../migrations/000001_baseline.sql"),
            include_str!("../migrations/000002_functions_primary_key.sql"),
            include_str!("../migrations/000003_functions_unique_active_slug.sql"),
            include_str!("../migrations/000004_apps_unique_active_name.sql"),
            include_str!("../migrations/000005_spans_is_deferred.sql"),
        ] {
            let up = source.split("-- +goose Down").next().unwrap();
            exec(&mut c, up).await;
        }
        for source in [
            include_str!("../native_migrations/000001_event_outbox.sql"),
            include_str!("../native_migrations/000002_function_event_dedupe.sql"),
            include_str!("../native_migrations/000003_recovery_contract.sql"),
            include_str!("../native_migrations/000004_operation_intents.sql"),
        ] {
            exec(&mut c, source).await;
        }
        if five {
            exec(&mut c, FIVE).await;
        }
        drop(c);
        (dir, pool)
    }

    async fn v29_seal_db() -> (TempDir, SqlitePool) {
        let (dir, pool) = db(true, false, false).await;
        let mut c = pool.acquire().await.unwrap();
        for source in [
            include_str!("../native_migrations/000016_batches.sql"),
            include_str!("../native_migrations/000027_terminal_deferred_events.sql"),
            include_str!("../native_migrations/000028_internal_batch_provenance.sql"),
            include_str!("../native_migrations/000029_terminal_batch_dispositions.sql"),
        ] {
            exec(&mut c, source).await;
        }
        drop(c);
        (dir, pool)
    }

    async fn batch_seal_db() -> (TempDir, SqlitePool) {
        let (dir, pool) = v29_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        exec(
            &mut c,
            include_str!("../native_migrations/000030_internal_batch_schedule_lookup_index.sql"),
        )
        .await;
        exec(
            &mut c,
            include_str!("../native_migrations/000031_terminal_compact_v2_manifest.sql"),
        )
        .await;
        drop(c);
        (dir, pool)
    }

    async fn held_batch_evidence(c: &mut SqliteConnection, held_kind: &str) -> (Value, String) {
        let batch_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned();
        let parent_run_id = crate::intake::ulid_string(&[1_u8; 16]);
        let source = json!({"identity":{"runId": parent_run_id}}).to_string();
        let mut evidence =
            fixture_with_generated(c, true, false, "Completed", "raw text <>&", &source).await;
        exec(c,&format!("INSERT INTO events(rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_ts) VALUES(2,{GENERATED},'received raw time','generated','inngest/function.finished',' {{\"x\": 1e0}} ','null','event raw time');
          INSERT INTO native_terminal_links VALUES({RUN},'event','generated:0',2,{GENERATED});")).await;
        sqlx::query(
            "INSERT INTO native_batches(batch_id,function_id,batch_key,fire_at_ms,event_bytes)
             VALUES(?, 'child', 'default', 200, 1)",
        )
        .bind(&batch_id)
        .execute(&mut *c)
        .await
        .unwrap();
        let provenance = json!({
            "v": 1,
            "parent_run_id": parent_run_id,
            "parent_outbox_id": 1,
            "parent_source_sha256": "5".repeat(64),
            "parent_schedule_sha256": "0".repeat(64),
            "terminal_sha256": "1".repeat(64),
            "status": "Completed",
            "generated_index": 0,
            "event_rowid": 2,
            "external_event_id": "generated",
            "internal_event_id": "pinned",
        });
        let source_provenance = json!({"event_json":"{}", "provenance": provenance});
        sqlx::query(
            "INSERT INTO native_batch_items(batch_id,seq,event_id,event_internal_id,event,source_provenance)
             VALUES(?,0,'generated',x'04040404040404040404040404040404','{}',?)",
        )
        .bind(&batch_id)
        .bind(source_provenance.to_string())
        .execute(&mut *c)
        .await
        .unwrap();
        let disposition = if held_kind == "batch_held" {
            json!({"kind":"batch_held", "batch_id":batch_id})
        } else {
            json!({"kind":"batch_started_and_held", "held_batch_id":batch_id, "scheduled":null})
        };
        evidence["matches"] = json!([{
            "generated_index":0,
            "function_id":"child",
            "app_id":"app",
            "function_version":7,
            "configuration_sha256":"2".repeat(64),
            "matching_trigger_indices":[0],
            "disposition":disposition
        }]);
        (evidence, batch_id)
    }

    async fn started_and_held_schedule_evidence(
        c: &mut SqliteConnection,
        source_version: u32,
        scheduled_batch_id: &str,
        conflicting_top_level_function_id: bool,
    ) -> Value {
        let (mut evidence, _held_batch_id) = held_batch_evidence(c, "batch_started_and_held").await;
        let child_run_id = ulid::Ulid::from_bytes([3_u8; 16]).to_string();
        let event_internal_id = ulid::Ulid::from_bytes([4_u8; 16]).to_string();
        let batch_bytes = ulid::Ulid::from_string(scheduled_batch_id)
            .unwrap()
            .to_bytes();
        let batch_hex = batch_bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let schedule = json!({
            "identity": {
                "runId": child_run_id,
                "functionId": "child",
                "accountId": "a",
                "envId": "w",
                "appId": "app"
            },
            "internal_event_id": event_internal_id,
            "function": {"version": 7},
            "event": {"id": "generated", "name": "test/batch", "data": {}, "ts": 2_000_000_000_000i64, "user": {}},
            "received_at_ms": 2_000_000_000_000i64,
            "scheduled_at_ms": 2_000_000_000_000i64,
            "batch": {"id": scheduled_batch_id, "events": []}
        });
        let child_source = match source_version {
            1 => {
                let mut source = schedule.as_object().unwrap().clone();
                source.insert("v".into(), json!(1));
                serde_json::Value::Object(source).to_string()
            }
            4 => {
                let mut source = json!({"v": 4, "schedule": schedule, "members": [{}]});
                if conflicting_top_level_function_id {
                    source["identity"] = json!({"functionId": "child"});
                    source["schedule"]["identity"]["functionId"] = json!("forged");
                }
                source.to_string()
            }
            other => panic!("unsupported scheduled batch source version {other}"),
        };
        exec(
            c,
            &format!(
                "INSERT INTO function_runs(rowid,run_id,run_started_at,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
                 VALUES(2,{CHILD},'child raw time','child',7,'event',{GENERATED},x'{}','w');
                 INSERT INTO native_run_status(rowid,run_id,function_id,event_internal_id,status)
                 VALUES(2,{CHILD},'child',{GENERATED},'queued');",
                batch_hex
            ),
        )
        .await;
        sqlx::query(
            "INSERT INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256)
             VALUES(2,'a','w',?,'schedule_run',?,'witness',?)",
        )
        .bind(format!("schedule:{child_run_id}"))
        .bind(&child_source)
        .bind("3".repeat(64))
        .execute(&mut *c)
        .await
        .unwrap();
        exec(
            c,
            &format!(
                "INSERT INTO native_terminal_links VALUES
                 ({RUN},'source','child:0:child',2,NULL),
                 ({RUN},'status','child:0:child',NULL,{CHILD}),
                 ({RUN},'run','child:0:child',2,{CHILD});"
            ),
        )
        .await;
        evidence["matches"][0]["disposition"]["scheduled"] = json!({
            "batch_id": scheduled_batch_id,
            "run_association": {
                "rowid": 2,
                "run_id": vec![3; 16],
                "run_started_at": "child raw time",
                "function_id": "child",
                "function_version": 7,
                "trigger_type": "event",
                "event_id": vec![4; 16],
                "batch_id": batch_bytes,
                "original_run_id": null,
                "cron": null,
                "workspace_id": "w",
                "original_row_json": "[]"
            },
            "internal_event_id": vec![4; 16],
            "outbox": {
                "id": 2,
                "account_id": "a",
                "workspace_id": "w",
                "dedupe_key": format!("schedule:{child_run_id}"),
                "kind": "schedule_run",
                "payload": child_source
            },
            "source_payload": child_source,
            "source_sha256": "3".repeat(64)
        });
        evidence
    }
    fn run_snapshot(child: bool) -> Value {
        let run = vec![if child { 3 } else { 1 }; 16];
        let event = vec![if child { 4 } else { 2 }; 16];
        let values = json!([
            run,
            "run raw time",
            if child { "child" } else { "parent" },
            7,
            "event",
            event,
            null,
            null,
            null,
            "w"
        ]);
        json!({"rowid":if child {2} else {1},"run_id":values[0],"run_started_at":values[1],"function_id":values[2],"function_version":7,"trigger_type":"event","event_id":values[5],"batch_id":null,"original_run_id":null,"cron":null,"workspace_id":"w","original_row_json":values.to_string()})
    }
    fn event_snapshot(generated: bool) -> Value {
        let values = json!([
            vec![if generated { 4 } else { 2 }; 16],
            null,
            null,
            null,
            null,
            "received raw time",
            if generated { "generated" } else { "external" },
            if generated {
                "inngest/function.finished"
            } else {
                "input"
            },
            " {\"x\": 1e0} ",
            "null",
            null,
            "event raw time"
        ]);
        let mut v = json!({"rowid":if generated {2} else {1},"internal_id":values[0],"account_id":null,"workspace_id":null,"source":null,"source_id":null,"received_at":values[5],"event_id":values[6],"event_name":values[7],"event_data":values[8],"event_user":"null","event_v":null,"event_ts":values[11],"original_row_json":values.to_string()});
        if generated {
            v["generated_index"] = json!(0);
            v["publication_json"] = json!("{}");
            v["delivery_event_json"] = json!("{}");
        }
        v
    }
    // Synthetic SQL data exercises storage conditions only. It is never a
    // positively inspected terminal/native/A receipt or an integration success.
    async fn fixture(c: &mut SqliteConnection, child: bool) -> Value {
        fixture_with(c, child, "Completed", "raw text <>&").await
    }
    async fn fixture_with(
        c: &mut SqliteConnection,
        child: bool,
        status: &str,
        output: &str,
    ) -> Value {
        fixture_with_source(c, child, status, output, "source").await
    }
    async fn fixture_with_source(
        c: &mut SqliteConnection,
        child: bool,
        status: &str,
        output: &str,
        parent_source: &str,
    ) -> Value {
        fixture_with_generated(c, child, child, status, output, parent_source).await
    }
    async fn fixture_with_generated(
        c: &mut SqliteConnection,
        generated_event: bool,
        child: bool,
        status: &str,
        output: &str,
        parent_source: &str,
    ) -> Value {
        exec(c,&format!("INSERT INTO events(rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_ts) VALUES(1,{EVENT},'received raw time','external','input',' {{\"x\": 1e0}} ','null','event raw time');
        INSERT INTO function_runs(rowid,run_id,run_started_at,function_id,function_version,event_id,workspace_id) VALUES(1,{RUN},'run raw time','parent',7,{EVENT},'w');
        INSERT INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(1,{RUN},'parent',{EVENT},'queued');")).await;
        sqlx::query("INSERT INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256) VALUES(1,'a','w','parent','schedule_run',?,'witness',?)")
            .bind(parent_source)
            .bind("0".repeat(64))
            .execute(&mut *c)
            .await
            .unwrap();
        let mut generated = vec![];
        let mut matches = vec![];
        if generated_event {
            generated.push(json!({"generated_index":0,"external_id":"generated","internal_id":"pinned","publication_json":"{}","delivery_event_json":"{}","sql_data_json":" {\"x\": 1e0} ","sql_user_json":"null"}));
        }
        let payload = json!({"v":1,"metadata_identifier":"{}","completed_step_count":0,"finished_at_ms":1893456000000i64,"output":{"representation":"Text","value":"raw text <>&"},"error_json":null,"source":{"authority":{"kind":"schedule","outbox_id":1},"run_id":vec![1;16],"source_payload":parent_source,"source_sha256":"5".repeat(64),"schedule_sha256":"0".repeat(64)},"status":status,"finish_output":output,"finished_at":"2030-01-01T00:00:00.000Z","generated_events":generated});
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
            .bind(vec![1u8; 16])
            .bind(payload.to_string())
            .execute(&mut *c)
            .await
            .unwrap();
        sqlx::query("INSERT INTO function_finishes(rowid,run_id,status,output,completed_step_count,created_at) VALUES(1,?, ?, ?,0,'2030-01-01T00:00:00.000Z')").bind(vec![1u8;16]).bind(status).bind(output).execute(&mut *c).await.unwrap();
        sqlx::query("UPDATE native_run_status SET status=? WHERE run_id=?")
            .bind(status.to_ascii_lowercase())
            .bind(vec![1u8; 16])
            .execute(&mut *c)
            .await
            .unwrap();
        exec(c,&format!("
        INSERT INTO native_terminal_links VALUES({RUN},'source','parent',1,NULL),({RUN},'status','parent',NULL,{RUN}),({RUN},'run','parent',1,{RUN}),({RUN},'event','parent',1,{EVENT}),({RUN},'finish','finish',1,{RUN});")).await;
        if child {
            exec(c,&format!("INSERT INTO events(rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_ts) VALUES(2,{GENERATED},'received raw time','generated','inngest/function.finished',' {{\"x\": 1e0}} ','null','event raw time');
            INSERT INTO function_runs(rowid,run_id,run_started_at,function_id,function_version,event_id,workspace_id) VALUES(2,{CHILD},'run raw time','child',7,{GENERATED},'w');
            INSERT INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(2,{CHILD},'child',{GENERATED},'queued');
            INSERT INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload) VALUES(2,'a','w','child','schedule_run','child source');
            INSERT INTO native_function_event_dedupe VALUES('a','w','child','generated',{CHILD},100,200);
            INSERT INTO native_terminal_links VALUES({RUN},'event','generated:0',2,{GENERATED}),({RUN},'source','child:0:child',2,NULL),({RUN},'status','child:0:child',NULL,{CHILD}),({RUN},'run','child:0:child',2,{CHILD});")).await;
            matches.push(json!({"generated_index":0,"function_id":"child","app_id":"app","function_version":7,"configuration_sha256":"2".repeat(64),"matching_trigger_indices":[0],"disposition":{"kind":"scheduled","reservation":{"account_id":"a","workspace_id":"w","function_id":"child","event_id":"generated","run_id":vec![3;16],"created_at_ms":100,"expires_at_ms":200},"run_association":run_snapshot(true),"internal_event_id":vec![4;16],"outbox":{"id":2,"account_id":"a","workspace_id":"w","dedupe_key":"child","kind":"schedule_run","payload":"child source"},"source_payload":"child source","source_sha256":"3".repeat(64)}}));
        }
        json!({"v":1,"terminal_sha256":"1".repeat(64),"parent_run":run_snapshot(false),"parent_event":event_snapshot(false),"finish":{"rowid":1,"run_id":vec![1;16],"status":status,"completed_step_count":0,"created_at":"2030-01-01T00:00:00.000Z","output":output},"generated_events":if generated_event {vec![event_snapshot(true)]} else {vec![]},"matches":matches})
    }

    async fn compact_v2_fixture(c: &mut SqliteConnection) -> Value {
        compact_v2_fixture_with_projection(
            c,
            json!([{
                "input_index": 0,
                "kind": "finished",
                "external_id": "generated",
                "internal_id": "pinned"
            }]),
            json!([]),
        )
        .await
    }

    async fn compact_v2_fixture_with_projection(
        c: &mut SqliteConnection,
        lifecycle: Value,
        deferred_events: Value,
    ) -> Value {
        exec(c,&format!("INSERT INTO events(rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_ts) VALUES(1,{EVENT},'received raw time','external','input','{{}}','null','event raw time');
          INSERT INTO function_runs(rowid,run_id,run_started_at,function_id,function_version,event_id,workspace_id) VALUES(1,{RUN},'run raw time','parent',7,{EVENT},'w');
          INSERT INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(1,{RUN},'parent',{EVENT},'queued');
          INSERT INTO events(rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_ts) VALUES(2,{GENERATED},'generated received','generated','inngest/function.finished','{{}}','null','generated ts');")).await;
        sqlx::query("INSERT INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256) VALUES(1,'a','w','parent','schedule_run','source','witness',?)")
            .bind("0".repeat(64))
            .execute(&mut *c)
            .await
            .unwrap();
        let payload = json!({
            "v": 2,
            "source": {
                "authority": {"kind":"schedule", "outbox_id":1},
                "run_id": vec![1u8; 16],
                "source_payload": "source",
                "source_sha256": "5".repeat(64),
                "schedule_sha256": "0".repeat(64)
            },
            "metadata_identifier":"{}",
            "status":"Completed",
            "completed_step_count":0,
            "finished_at_ms":1893456000000i64,
            "finished_at":"2030-01-01T00:00:00.000Z",
            "output":{"representation":"Text","value":"raw text <>&"},
            "error_json":null,
            "finish_output":"raw text <>&",
            "compact_projection": {
                "v":2,
                "status":"Completed",
                "finished_at_ms":1893456000000i64,
                "function_slug":"parent",
                "parent_run_id":ulid::Ulid::from_bytes([1;16]).to_string(),
                "input_events":[{"id":"external","name":"input","data":{},"ts":1,"user":null,"meta":null,"v":null}],
                "output":{"representation":"Text","value":"raw text <>&"},
                "error_json":null,
                "lifecycle":lifecycle,
                "deferred_events":deferred_events
            }
        });
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
            .bind(vec![1u8; 16])
            .bind(payload.to_string())
            .execute(&mut *c)
            .await
            .unwrap();
        sqlx::query("INSERT INTO function_finishes(rowid,run_id,status,output,completed_step_count,created_at) VALUES(1,?,'Completed','raw text <>&',0,'2030-01-01T00:00:00.000Z')")
            .bind(vec![1u8;16])
            .execute(&mut *c)
            .await
            .unwrap();
        sqlx::query("UPDATE native_run_status SET status='completed' WHERE run_id=?")
            .bind(vec![1u8; 16])
            .execute(&mut *c)
            .await
            .unwrap();
        exec(c,&format!("INSERT INTO native_terminal_links VALUES({RUN},'source','parent',1,NULL),({RUN},'status','parent',NULL,{RUN}),({RUN},'run','parent',1,{RUN}),({RUN},'event','parent',1,{EVENT}),({RUN},'finish','finish',1,{RUN}),({RUN},'event','generated:0',2,{GENERATED});")).await;
        json!({
            "v":2,
            "terminal_sha256":"1".repeat(64),
            "parent_run": {
                "rowid":1,
                "run_id":vec![1u8;16],
                "event_id":vec![2u8;16],
                "function_id":"parent",
                "function_version":7,
                "workspace_id":"w",
                "row_sha256":"2".repeat(64)
            },
            "parent_event": {
                "rowid":1,
                "internal_id":vec![2u8;16],
                "event_id":"external",
                "row_sha256":"3".repeat(64)
            },
            "finish": {
                "rowid":1,
                "run_id":vec![1u8;16],
                "status":"Completed",
                "completed_step_count":0,
                "created_at":"2030-01-01T00:00:00.000Z",
                "output_sha256":"4".repeat(64)
            },
            "generated_events":[{
                "generated_index":0,
                "rowid":2,
                "internal_id":vec![4u8;16],
                "external_id":"generated",
                "event_sha256":"5".repeat(64)
            }],
            "matches":[]
        })
    }
    async fn seal(
        c: &mut SqliteConnection,
        e: &Value,
    ) -> Result<sqlx::sqlite::SqliteQueryResult, sqlx::Error> {
        sqlx::query("UPDATE native_finalizations SET match_evidence=? WHERE run_id=?")
            .bind(e.to_string())
            .bind(vec![1u8; 16])
            .execute(c)
            .await
    }
    async fn bytes(c: &mut SqliteConnection) -> Vec<(String, Vec<String>)> {
        let mut all = vec![];
        for table in [
            "native_finalizations",
            "native_outbox",
            "native_run_status",
            "function_runs",
            "events",
            "function_finishes",
            "native_terminal_anchors",
            "native_terminal_links",
            "native_terminal_inventory",
            "native_terminal_skipped",
            "native_terminal_evidence_v2",
        ] {
            let exists: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?",
            )
            .bind(table)
            .fetch_one(&mut *c)
            .await
            .unwrap();
            if exists == 0 {
                continue;
            }
            let names: Vec<String> =
                sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
                    .bind(table)
                    .fetch_all(&mut *c)
                    .await
                    .unwrap();
            let cols = names
                .iter()
                .map(|n| format!("json_array(typeof(\"{n}\"),hex(CAST(\"{n}\" AS BLOB)))"))
                .collect::<Vec<_>>()
                .join(",");
            let rowid = if table.starts_with("native_terminal_") {
                ""
            } else {
                "rowid,"
            };
            let query = format!("SELECT json_array({rowid}{cols}) FROM {table} ORDER BY 1");
            let rows = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
                .fetch_all(&mut *c)
                .await
                .unwrap();
            all.push((table.to_owned(), rows));
        }
        all
    }
    async fn denied(c: &mut SqliteConnection, sql: &str, diagnostic: &str) {
        let before = bytes(c).await;
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let error = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
            .execute(&mut *tx)
            .await
            .expect_err(sql);
        assert!(error.to_string().contains(diagnostic), "{sql}: {error}");
        // Check statement atomicity before committing the surviving transaction.
        assert_eq!(bytes(&mut tx).await, before, "before commit {sql}");
        tx.commit().await.unwrap();
        assert_eq!(bytes(c).await, before, "{sql}");
        exec(c, "BEGIN IMMEDIATE; COMMIT;").await;
        assert_eq!(bytes(c).await, before, "after commit {sql}");
    }

    async fn insert_v2(c: &mut SqliteConnection, evidence: &Value) -> Result<(), sqlx::Error> {
        sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
            .bind(vec![1u8; 16])
            .bind(evidence.to_string())
            .execute(c)
            .await
            .map(|_| ())
    }

    #[tokio::test]
    async fn v31_preserves_sealed_v1_bytes_and_rejects_a_mixed_sidecar() {
        let (_dir, pool) = v29_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let evidence = fixture(&mut c, false).await;
        seal(&mut c, &evidence).await.unwrap();
        let before: (String, String, i64) = sqlx::query_as(
            "SELECT f.payload,f.match_evidence,a.sealed
             FROM native_finalizations f JOIN native_terminal_anchors a ON a.run_id=f.run_id
             WHERE f.run_id=?",
        )
        .bind(vec![1u8; 16])
        .fetch_one(&mut *c)
        .await
        .unwrap();
        assert_eq!(before.2, 1);

        exec(
            &mut c,
            include_str!("../native_migrations/000030_internal_batch_schedule_lookup_index.sql"),
        )
        .await;
        exec(
            &mut c,
            include_str!("../native_migrations/000031_terminal_compact_v2_manifest.sql"),
        )
        .await;
        let after: (String, String, i64) = sqlx::query_as(
            "SELECT f.payload,f.match_evidence,a.sealed
             FROM native_finalizations f JOIN native_terminal_anchors a ON a.run_id=f.run_id
             WHERE f.run_id=?",
        )
        .bind(vec![1u8; 16])
        .fetch_one(&mut *c)
        .await
        .unwrap();
        assert_eq!(
            after, before,
            "forward migration must preserve exact V1 bytes"
        );
        assert!(
            insert_v2(&mut c, &json!({"v":2,"matches":[]}))
                .await
                .is_err(),
            "V1 and V2 evidence must not coexist"
        );
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        super::validate_storage(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn compact_v2_empty_manifest_seals_atomically_and_stays_separate_from_v1() {
        let (_dir, pool) = batch_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let evidence = compact_v2_fixture(&mut c).await;

        // Force the AFTER INSERT anchor seal to fail. The sidecar insertion
        // and anchor transition must roll back as one SQLite statement.
        exec(
            &mut c,
            "CREATE TRIGGER test_reject_v2_anchor BEFORE UPDATE ON native_terminal_anchors
             BEGIN SELECT RAISE(ABORT,'forced v2 anchor rollback'); END;",
        )
        .await;
        let before = bytes(&mut c).await;
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let error =
            sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
                .bind(vec![1u8; 16])
                .bind(evidence.to_string())
                .execute(&mut *tx)
                .await
                .unwrap_err();
        assert!(error.to_string().contains("forced v2 anchor rollback"));
        assert_eq!(
            bytes(&mut tx).await,
            before,
            "failed anchor seal left a sidecar"
        );
        tx.rollback().await.unwrap();
        exec(&mut c, "DROP TRIGGER test_reject_v2_anchor").await;

        insert_v2(&mut c, &evidence).await.unwrap();

        let (sealed, match_evidence, evidence_bytes): (i64, Option<String>, String) =
            sqlx::query_as(
                "SELECT a.sealed,f.match_evidence,e.evidence
                 FROM native_terminal_anchors a
                 JOIN native_finalizations f ON f.run_id=a.run_id
                 JOIN native_terminal_evidence_v2 e ON e.run_id=a.run_id
                 WHERE a.run_id=?",
            )
            .bind(vec![1u8; 16])
            .fetch_one(&mut *c)
            .await
            .unwrap();
        assert_eq!(sealed, 1);
        assert_eq!(
            match_evidence, None,
            "V2 must not rewrite V1 evidence bytes"
        );
        assert_eq!(evidence_bytes, evidence.to_string());

        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        super::validate_receipt_storage(&mut tx, &[1; 16])
            .await
            .unwrap();
        super::validate_storage(&mut tx).await.unwrap();
        tx.commit().await.unwrap();

        for (sql, diagnostic) in [
            (
                "UPDATE native_finalizations SET payload='{}' WHERE run_id=x'01010101010101010101010101010101'",
                "receipt identity",
            ),
            (
                "UPDATE native_finalizations SET match_evidence='{}' WHERE run_id=x'01010101010101010101010101010101'",
                "receipt identity",
            ),
            (
                "UPDATE native_terminal_evidence_v2 SET evidence='{}' WHERE run_id=x'01010101010101010101010101010101'",
                "compact terminal evidence is immutable",
            ),
            (
                "DELETE FROM native_terminal_evidence_v2 WHERE run_id=x'01010101010101010101010101010101'",
                "compact terminal evidence is retained",
            ),
        ] {
            denied(&mut c, sql, diagnostic).await;
        }
    }

    #[tokio::test]
    async fn compact_v2_rejects_nonempty_or_mismatched_manifest_without_partial_anchor() {
        let (_dir, pool) = batch_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let base = compact_v2_fixture(&mut c).await;

        let mut cases = Vec::new();
        let mut nonempty = base.clone();
        nonempty["matches"] = json!([{"generated_index":0,"function_id":"child"}]);
        cases.push(nonempty);
        let mut wrong_index = base.clone();
        wrong_index["generated_events"][0]["generated_index"] = json!(1);
        cases.push(wrong_index);
        let mut wrong_row = base.clone();
        wrong_row["generated_events"][0]["rowid"] = json!(99);
        cases.push(wrong_row);
        let mut wrong_internal = base.clone();
        wrong_internal["generated_events"][0]["internal_id"] = json!(vec![9; 16]);
        cases.push(wrong_internal);
        let mut wrong_external = base.clone();
        wrong_external["generated_events"][0]["external_id"] = json!("other");
        cases.push(wrong_external);
        let mut wrong_parent = base.clone();
        wrong_parent["parent_run"]["function_id"] = json!("wrong-function");
        cases.push(wrong_parent);

        for evidence in cases {
            let before = bytes(&mut c).await;
            let error = insert_v2(&mut c, &evidence).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("invalid compact terminal evidence"),
                "unexpected error: {error}"
            );
            assert_eq!(bytes(&mut c).await, before);
            let (sealed, sidecars): (i64, i64) = sqlx::query_as(
                "SELECT a.sealed,(SELECT count(*) FROM native_terminal_evidence_v2 e WHERE e.run_id=a.run_id)
                 FROM native_terminal_anchors a WHERE a.run_id=?",
            )
            .bind(vec![1u8; 16])
            .fetch_one(&mut *c)
            .await
            .unwrap();
            assert_eq!((sealed, sidecars), (0, 0));
        }
    }

    #[tokio::test]
    async fn compact_v2_rejects_projection_and_evidence_over_bounds() {
        let lifecycle_one = json!([{
            "input_index": 0,
            "kind": "finished",
            "external_id": "generated",
            "internal_id": "pinned"
        }]);
        let lifecycle_many = json!(vec![
            json!({
                "input_index": 0,
                "kind": "finished",
                "external_id": "generated",
                "internal_id": "pinned"
            });
            2001
        ]);
        for (lifecycle, deferred_events) in [
            (lifecycle_many, json!([])),
            (lifecycle_one, json!(vec![json!({}); 21])),
        ] {
            let (_dir, pool) = batch_seal_db().await;
            let mut c = pool.acquire().await.unwrap();
            let evidence =
                compact_v2_fixture_with_projection(&mut c, lifecycle, deferred_events).await;
            let error = insert_v2(&mut c, &evidence).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("invalid compact terminal evidence manifest"),
                "projection bound was not the rejecting invariant: {error}"
            );
            let sidecars: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?",
            )
            .bind(vec![1u8; 16])
            .fetch_one(&mut *c)
            .await
            .unwrap();
            assert_eq!(sidecars, 0);
        }

        let (_dir, pool) = batch_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let mut oversized = compact_v2_fixture(&mut c).await;
        oversized["padding"] = json!("x".repeat(4_194_305));
        let error = insert_v2(&mut c, &oversized).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid compact terminal evidence manifest"),
            "evidence byte bound was not the rejecting invariant: {error}"
        );
        let sidecars: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(vec![1u8; 16])
                .fetch_one(&mut *c)
                .await
                .unwrap();
        assert_eq!(sidecars, 0);
    }

    #[tokio::test]
    async fn compact_v2_anchor_cannot_bypass_v1_seal_or_mix_evidence_formats() {
        let (_dir, pool) = batch_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let v2 = compact_v2_fixture(&mut c).await;
        let v1 = json!({
            "v":1,
            "terminal_sha256":"1".repeat(64),
            "parent_run":run_snapshot(false),
            "parent_event":event_snapshot(false),
            "finish":{"rowid":1,"run_id":vec![1;16],"status":"Completed","completed_step_count":0,"created_at":"2030-01-01T00:00:00.000Z","output":"raw text <>&"},
            "generated_events":[],
            "matches":[]
        });
        let error = seal(&mut c, &v1).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("mismatched terminal retention seal")
        );
        let sealed: i64 =
            sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
                .bind(vec![1u8; 16])
                .fetch_one(&mut *c)
                .await
                .unwrap();
        assert_eq!(sealed, 0, "V1 trigger must reject a v2 terminal payload");

        // Restore the valid V2 payload and use its sidecar. V1 evidence stays
        // NULL, so the two seal paths cannot be combined.
        insert_v2(&mut c, &v2).await.unwrap();
        assert!(
            seal(&mut c, &v1).await.is_err(),
            "sealed V2 accepted V1 evidence"
        );
        let (sealed, match_evidence): (i64, Option<String>) = sqlx::query_as(
            "SELECT a.sealed,f.match_evidence FROM native_terminal_anchors a
             JOIN native_finalizations f ON f.run_id=a.run_id WHERE a.run_id=?",
        )
        .bind(vec![1u8; 16])
        .fetch_one(&mut *c)
        .await
        .unwrap();
        assert_eq!(sealed, 1);
        assert_eq!(match_evidence, None);
    }

    #[tokio::test]
    async fn receipt_scoped_storage_validation_rejects_link_and_inventory_drift_and_rolls_back() {
        let (_dir, pool) = db(true, true, true).await;
        let mut c = pool.acquire().await.unwrap();
        let evidence = fixture(&mut c, false).await;
        seal(&mut c, &evidence).await.unwrap();
        let run_id = [1u8; 16];

        for (drop_trigger, mutation) in [
            (
                "DROP TRIGGER native_terminal_link_delete;",
                "DELETE FROM native_terminal_links WHERE receipt_run_id = x'01010101010101010101010101010101' AND kind = 'event' AND role = 'parent';",
            ),
            (
                "DROP TRIGGER native_terminal_inventory_delete;",
                "DELETE FROM native_terminal_inventory WHERE kind = 'event' AND target_rowid = 1;",
            ),
        ] {
            let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("{drop_trigger} {mutation}")))
                .execute(&mut *tx)
                .await
                .unwrap();
            assert!(
                super::validate_receipt_storage(&mut tx, &run_id)
                    .await
                    .is_err()
            );
            tx.rollback().await.unwrap();

            let mut verify = c.begin().await.unwrap();
            super::validate_receipt_storage(&mut verify, &run_id)
                .await
                .unwrap();
            verify.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn global_validation_rejects_an_unrelated_invalid_receipt_association() {
        let (_dir, pool) = db(true, true, true).await;
        let mut c = pool.acquire().await.unwrap();
        let evidence = fixture(&mut c, false).await;
        seal(&mut c, &evidence).await.unwrap();

        let unrelated = [0x99_u8; 16];
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?, '{\"v\":1}')")
            .bind(unrelated.as_slice())
            .execute(&mut *c)
            .await
            .unwrap();
        exec(&mut c, "DROP TRIGGER native_terminal_anchor_update").await;
        sqlx::query("UPDATE native_terminal_anchors SET sealed=1 WHERE run_id=?")
            .bind(unrelated.as_slice())
            .execute(&mut *c)
            .await
            .unwrap();

        let invalid_association: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_terminal_invalid_associations WHERE run_id=?)",
        )
        .bind(unrelated.as_slice())
        .fetch_one(&mut *c)
        .await
        .unwrap();
        assert_eq!(invalid_association, 1);

        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        assert!(super::validate_storage(&mut tx).await.is_err());
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn parent_terminal_status_bound_at_seal_and_reopen() {
        for foreign in [false, true] {
            for recursive in [false, true] {
                let (_dir, pool) = db(true, foreign, recursive).await;
                let mut c = pool.acquire().await.unwrap();
                exec(&mut c, "BEGIN IMMEDIATE").await;
                let evidence = fixture_with(&mut c, true, "Failed", "raw text <>&").await;
                let guard: String = sqlx::query_scalar(
                    "SELECT sql FROM sqlite_master WHERE name='native_terminal_status_update'",
                )
                .fetch_one(&mut *c)
                .await
                .unwrap();
                exec(&mut c, "DROP TRIGGER native_terminal_status_update; UPDATE native_run_status SET status='completed' WHERE rowid=1").await;
                exec(&mut c, &guard).await;
                assert!(
                    seal(&mut c, &evidence).await.is_err(),
                    "mismatched parent must not seal"
                );
                exec(&mut c, "DROP TRIGGER native_terminal_status_update; UPDATE native_run_status SET status='failed' WHERE rowid=1").await;
                exec(&mut c, &guard).await;
                seal(&mut c, &evidence).await.unwrap();
                exec(&mut c, "COMMIT").await;
                for status in ["completed", "skipped", "running"] {
                    let before = bytes(&mut c).await;
                    let result = sqlx::query("UPDATE native_run_status SET status=? WHERE rowid=1")
                        .bind(status)
                        .execute(&mut *c)
                        .await;
                    assert!(result.is_err(), "sealed failed to {status} accepted");
                    assert_eq!(bytes(&mut c).await, before);
                }
                exec(&mut c, "UPDATE native_run_status SET status='running' WHERE rowid=2; UPDATE native_run_status SET status='completed' WHERE rowid=2; UPDATE native_run_status SET blocked_reason='diagnostic' WHERE rowid=1").await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                super::validate_storage(&mut tx).await.unwrap();
                tx.commit().await.unwrap();
                exec(&mut c, "DROP TRIGGER native_terminal_status_update; UPDATE native_run_status SET status='completed' WHERE rowid=1").await;
                exec(&mut c, &guard).await;
                let restored: String = sqlx::query_scalar(
                    "SELECT sql FROM sqlite_master WHERE name='native_terminal_status_update'",
                )
                .fetch_one(&mut *c)
                .await
                .unwrap();
                assert_eq!(restored, guard);
                let mismatch: i64 = sqlx::query_scalar("SELECT count(*) FROM native_terminal_physical_rows p WHERE NOT EXISTS (SELECT 1 FROM native_terminal_inventory i WHERE i.kind=p.kind AND i.target_rowid=p.target_rowid)").fetch_one(&mut *c).await.unwrap();
                assert_eq!(mismatch, 0);
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                assert!(
                    super::validate_storage(&mut tx).await.is_err(),
                    "restored-schema status mismatch accepted"
                );
                tx.rollback().await.unwrap();
                drop(c);
                pool.close().await;
            }
        }
    }

    #[tokio::test]
    async fn nul_finish_text_round_trips_on_linked_sqlite() {
        let (_dir, pool) = db(true, true, false).await;
        let mut c = pool.acquire().await.unwrap();
        let version: String = sqlx::query_scalar("SELECT sqlite_version()")
            .fetch_one(&mut *c)
            .await
            .unwrap();
        println!("linked SQLite {version}");
        exec(&mut c, "BEGIN IMMEDIATE").await;
        let evidence = fixture_with(&mut c, false, "Failed", "a\0b").await;
        seal(&mut c, &evidence).await.unwrap();
        exec(&mut c, "COMMIT").await;
        let output: String =
            sqlx::query_scalar("SELECT output FROM function_finishes WHERE rowid=1")
                .fetch_one(&mut *c)
                .await
                .unwrap();
        assert_eq!(output.as_bytes(), b"a\0b");
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        super::validate_storage(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn retained_bytes_and_replace_victims_cover_all_pragmas() {
        for foreign in [false, true] {
            for recursive in [false, true] {
                let (_dir, pool) = db(true, foreign, recursive).await;
                let mut c = pool.acquire().await.unwrap();
                exec(&mut c, "BEGIN IMMEDIATE").await;
                let e = fixture(&mut c, false).await;
                seal(&mut c, &e).await.unwrap();
                exec(&mut c, "COMMIT").await;
                let cases = [
                    ("DELETE FROM native_finalizations", "terminal receipt must"),
                    (
                        "UPDATE native_finalizations SET rowid=9",
                        "receipt identity",
                    ),
                    (
                        "UPDATE native_finalizations SET created_at='changed'",
                        "receipt identity",
                    ),
                    (
                        "UPDATE native_finalizations SET payload='changed'",
                        "receipt and evidence",
                    ),
                    (
                        "INSERT OR REPLACE INTO native_finalizations(rowid,run_id,payload) VALUES(1,x'09090909090909090909090909090909','{}')",
                        "terminal",
                    ),
                    (
                        "UPDATE OR REPLACE native_finalizations SET run_id=x'09090909090909090909090909090909'",
                        "receipt and evidence",
                    ),
                    ("DELETE FROM native_outbox", "source must"),
                    (
                        "INSERT OR REPLACE INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload) VALUES(9,'a','w','parent','schedule_run','new')",
                        "terminal",
                    ),
                    (
                        "UPDATE OR REPLACE native_outbox SET dedupe_key='new'",
                        "immutable",
                    ),
                    ("DELETE FROM native_run_status", "status must"),
                    (
                        "UPDATE native_run_status SET function_id='changed'",
                        "status identity",
                    ),
                    (
                        "UPDATE native_run_status SET status='queued'",
                        "status identity",
                    ),
                    (
                        "INSERT OR REPLACE INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(1,x'09090909090909090909090909090909','other',zeroblob(16),'queued')",
                        "terminal",
                    ),
                    (
                        "UPDATE OR REPLACE native_run_status SET run_id=x'09090909090909090909090909090909'",
                        "status identity",
                    ),
                    ("DELETE FROM function_runs", "run must"),
                    ("UPDATE function_runs SET cron=''", "run identity"),
                    (
                        "INSERT INTO function_runs SELECT * FROM function_runs",
                        "terminal",
                    ),
                    (
                        "INSERT OR REPLACE INTO function_runs(rowid,run_id,function_version,event_id) VALUES(1,zeroblob(16),1,zeroblob(16))",
                        "terminal",
                    ),
                    (
                        "UPDATE OR REPLACE function_runs SET rowid=10",
                        "run identity",
                    ),
                    ("DELETE FROM events", "event must"),
                    ("UPDATE events SET event_user='{}'", "event identity"),
                    (
                        "INSERT OR REPLACE INTO events(rowid,event_id,event_name,event_ts) VALUES(1,'new','new','new')",
                        "terminal",
                    ),
                    ("DELETE FROM function_finishes", "finish must"),
                    (
                        "UPDATE function_finishes SET completed_step_count=1",
                        "finish identity",
                    ),
                    (
                        "INSERT INTO function_finishes SELECT * FROM function_finishes",
                        "terminal",
                    ),
                    (
                        "INSERT OR REPLACE INTO function_finishes(rowid,status) VALUES(1,'Failed')",
                        "terminal",
                    ),
                    ("DELETE FROM native_terminal_inventory", "cannot hide"),
                    (
                        "INSERT OR REPLACE INTO native_terminal_inventory VALUES('event',1)",
                        "inventory insertion",
                    ),
                    (
                        "UPDATE native_terminal_links SET role='changed'",
                        "associations are immutable",
                    ),
                    ("DELETE FROM native_terminal_links", "associations must"),
                ];
                for (sql, diag) in cases {
                    denied(&mut c, sql, diag).await;
                }
                // Distinct retained explicit-rowid victims of UPDATE OR REPLACE.
                exec(&mut c,"INSERT INTO native_run_status(rowid,run_id,function_id,event_internal_id,status) VALUES(20,zeroblob(16),'other',zeroblob(16),'queued'); INSERT INTO events(rowid,event_id,event_name,event_ts) VALUES(20,'other','other','other')").await;
                denied(
                    &mut c,
                    "UPDATE OR REPLACE native_run_status SET rowid=1 WHERE rowid=20",
                    "terminal",
                )
                .await;
                denied(
                    &mut c,
                    "UPDATE OR REPLACE events SET rowid=1 WHERE rowid=20",
                    "terminal",
                )
                .await;
                denied(
                    &mut c,
                    &format!("UPDATE OR REPLACE native_run_status SET run_id={RUN} WHERE rowid=20"),
                    "terminal",
                )
                .await;
                denied(&mut c, "INSERT OR REPLACE INTO events(rowid,event_id,event_name,event_ts) VALUES(40,'first','first','first'),(1,'victim','victim','victim')", "terminal").await;
                exec(&mut c,"INSERT INTO function_finishes(run_id,status,completed_step_count) VALUES(x'09090909090909090909090909090909','Completed',0)").await;
                denied(&mut c,"INSERT INTO native_finalizations(run_id,payload) VALUES(x'09090909090909090909090909090909','{}')","foreign finish").await;
                // Actual conflicts ignored before AFTER INSERT; safe progress UPSERT.
                exec(&mut c,&format!("INSERT OR IGNORE INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload) VALUES(1,'a','w','parent','schedule_run','ignored');
             INSERT INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload) VALUES(1,'a','w','parent','schedule_run','source') ON CONFLICT(id) DO UPDATE SET attempts=attempts+1;
             INSERT OR IGNORE INTO native_run_status(run_id,function_id,event_internal_id,status) VALUES({RUN},'ignored',{EVENT},'queued');
             UPDATE native_run_status SET blocked_reason='diagnostic',updated_at='updated',rowid=30 WHERE run_id={RUN};
             UPDATE native_finalizations SET reconciled_at='confirmed once'; UPDATE native_finalizations SET reconciled_at='confirmed once';")).await;
                denied(
                    &mut c,
                    "UPDATE native_finalizations SET reconciled_at='refresh'",
                    "receipt identity",
                )
                .await;
                denied(
                    &mut c,
                    "UPDATE native_finalizations SET reconciled_at=NULL",
                    "receipt identity",
                )
                .await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                super::validate_storage(&mut tx).await.unwrap();
                tx.commit().await.unwrap();
                drop(c);
                pool.close().await;
            }
        }
    }

    #[tokio::test]
    async fn sealing_requires_exact_complete_typed_snapshots_and_indexes() {
        for mutation in 0..11 {
            let (_dir, pool) = db(true, false, false).await;
            let mut c = pool.acquire().await.unwrap();
            exec(&mut c, "BEGIN IMMEDIATE").await;
            let mut e = fixture(&mut c, true).await;
            match mutation {
                0 => e["parent_event"]["account_id"] = json!(""),
                1 => e["parent_run"]["batch_id"] = json!(vec![0; 16]),
                2 => e["parent_event"]["original_row_json"] = json!("[]"),
                3 => e["finish"]["completed_step_count"] = json!(1),
                4 => e["matches"][0]["disposition"]["reservation"]["created_at_ms"] = json!(99),
                5 => e["matches"][0]["disposition"]["source_payload"] = json!("changed"),
                6 => {
                    let duplicate = e["matches"][0].clone();
                    e["matches"].as_array_mut().unwrap().push(duplicate);
                }
                7 => e["matches"][0]["generated_index"] = json!(1),
                8 => e["parent_run"]["run_id"] = json!(vec![1.0; 16]),
                9 => {
                    exec(&mut c,"DROP TRIGGER native_terminal_link_delete; DELETE FROM native_terminal_links WHERE kind='event' AND role='parent'").await;
                }
                _ => {
                    let guard: String = sqlx::query_scalar(
                        "SELECT sql FROM sqlite_master WHERE name='native_terminal_link_update'",
                    )
                    .fetch_one(&mut *c)
                    .await
                    .unwrap();
                    exec(&mut c,"DROP TRIGGER native_terminal_link_update; PRAGMA ignore_check_constraints=ON; UPDATE native_terminal_links SET target_id=CAST(target_id AS TEXT) WHERE kind='status'").await;
                    exec(&mut c, &guard).await;
                }
            }
            let error = seal(&mut c, &e).await.unwrap_err();
            assert!(
                error.to_string().contains("retention seal"),
                "case {mutation}: {error}"
            );
            exec(&mut c, "ROLLBACK").await;
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_finalizations")
                    .fetch_one(&mut *c)
                    .await
                    .unwrap(),
                0
            );
            drop(c);
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn batch_held_terminal_seal_binds_open_batch_member_provenance() {
        for held_kind in ["batch_held", "batch_started_and_held"] {
            let (_dir, pool) = batch_seal_db().await;
            let mut c = pool.acquire().await.unwrap();
            let (evidence, batch_id) = held_batch_evidence(&mut c, held_kind).await;
            seal(&mut c, &evidence).await.unwrap();
            let mut tx = c.begin().await.unwrap();
            super::validate_receipt_storage(&mut tx, &[1_u8; 16])
                .await
                .unwrap();
            tx.commit().await.unwrap();

            let (_dir, pool) = batch_seal_db().await;
            let mut c = pool.acquire().await.unwrap();
            let (mut evidence, _) = held_batch_evidence(&mut c, held_kind).await;
            if held_kind == "batch_held" {
                evidence["matches"][0]["disposition"]["batch_id"] =
                    json!("01ARZ3NDEKTSV4RRFFQ69G5FAX");
            } else {
                evidence["matches"][0]["disposition"]["held_batch_id"] =
                    json!("01ARZ3NDEKTSV4RRFFQ69G5FAX");
            }
            let error = seal(&mut c, &evidence).await.unwrap_err();
            assert!(error.to_string().contains("retention seal"), "{error}");
            assert_eq!(
                sqlx::query_scalar::<_, i64>(
                    "SELECT sealed FROM native_terminal_anchors WHERE run_id=?"
                )
                .bind([1_u8; 16].as_slice())
                .fetch_one(&mut *c)
                .await
                .unwrap(),
                0,
                "the failed {held_kind} seal must not mark the anchor sealed (batch {batch_id})"
            );

            let (_dir, pool) = batch_seal_db().await;
            let mut c = pool.acquire().await.unwrap();
            let (evidence, _) = held_batch_evidence(&mut c, held_kind).await;
            sqlx::query("UPDATE native_batch_items SET source_provenance=json_set(source_provenance,'$.provenance.terminal_sha256',?)")
                .bind("2".repeat(64))
                .execute(&mut *c)
                .await
                .unwrap();
            let error = seal(&mut c, &evidence).await.unwrap_err();
            assert!(error.to_string().contains("retention seal"), "{error}");
        }

        let (_dir, pool) = batch_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let held_batch_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let evidence = started_and_held_schedule_evidence(&mut c, 4, held_batch_id, false).await;
        let error = seal(&mut c, &evidence).await.unwrap_err();
        assert!(error.to_string().contains("retention seal"), "{error}");
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT sealed FROM native_terminal_anchors WHERE run_id=?"
            )
            .bind([1_u8; 16].as_slice())
            .fetch_one(&mut *c)
            .await
            .unwrap(),
            0,
            "a scheduled receipt may not alias the batch holding its incoming member"
        );

        let (_dir, pool) = batch_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let evidence =
            started_and_held_schedule_evidence(&mut c, 4, "01ARZ3NDEKTSV4RRFFQ69G5FAW", true).await;
        let error = seal(&mut c, &evidence).await.unwrap_err();
        assert!(error.to_string().contains("retention seal"), "{error}");
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT sealed FROM native_terminal_anchors WHERE run_id=?"
            )
            .bind([1_u8; 16].as_slice())
            .fetch_one(&mut *c)
            .await
            .unwrap(),
            0,
            "a v4 receipt must bind its nested function identity rather than a conflicting top-level field"
        );

        let (_dir, pool) = batch_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let evidence =
            started_and_held_schedule_evidence(&mut c, 1, "01ARZ3NDEKTSV4RRFFQ69G5FAW", false)
                .await;
        seal(&mut c, &evidence).await.unwrap();
        let mut tx = c.begin().await.unwrap();
        super::validate_receipt_storage(&mut tx, &[1_u8; 16])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn v29_preserves_single_event_scheduled_terminal_seals() {
        let (_dir, pool) = batch_seal_db().await;
        let mut c = pool.acquire().await.unwrap();
        let evidence = fixture(&mut c, true).await;
        seal(&mut c, &evidence).await.unwrap();
        let mut tx = c.begin().await.unwrap();
        super::validate_receipt_storage(&mut tx, &[1_u8; 16])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn skipped_child_is_conditional_historical_storage_only() {
        for foreign in [false, true] {
            for recursive in [false, true] {
                let (_dir, pool) = db(true, foreign, recursive).await;
                let mut c = pool.acquire().await.unwrap();
                exec(&mut c, "BEGIN IMMEDIATE").await;
                let evidence = fixture(&mut c, true).await;
                seal(&mut c, &evidence).await.unwrap();
                exec(&mut c, "COMMIT").await;
                denied(
                    &mut c,
                    "DELETE FROM function_runs WHERE rowid=2",
                    "run must",
                )
                .await;
                let projection = format!(
                    "UPDATE native_outbox SET outcome='skipped',completed_at='done',prepared_payload='child witness',prepared_sha256='{}' WHERE id=2",
                    "4".repeat(64)
                );
                exec(&mut c, "BEGIN IMMEDIATE").await;
                exec(&mut c, &projection).await;
                assert!(
                    sqlx::query("DELETE FROM function_runs WHERE rowid=2")
                        .execute(&mut *c)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("run must")
                );
                exec(&mut c, "ROLLBACK").await;
                // Same order and transaction as the existing A projection path;
                // this synthetic SQL data does not supply its required native proof.
                exec(&mut c, "BEGIN IMMEDIATE").await;
                exec(&mut c, &projection).await;
                exec(&mut c,"UPDATE native_run_status SET status='skipped' WHERE rowid=2; DELETE FROM function_runs WHERE rowid=2; COMMIT").await;
                assert_eq!(
                    sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_terminal_skipped")
                        .fetch_one(&mut *c)
                        .await
                        .unwrap(),
                    1
                );
                assert_eq!(
                    sqlx::query_scalar::<_, String>(
                        "SELECT match_evidence FROM native_finalizations"
                    )
                    .fetch_one(&mut *c)
                    .await
                    .unwrap(),
                    evidence.to_string()
                );
                assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM native_terminal_inventory WHERE kind='run' AND target_rowid=2").fetch_one(&mut *c).await.unwrap(),0);
                for sql in [
                    "DELETE FROM function_runs WHERE rowid=1",
                    "DELETE FROM native_terminal_skipped",
                    "DELETE FROM native_outbox WHERE id=2",
                    "DELETE FROM native_run_status WHERE rowid=2",
                    "DELETE FROM events WHERE rowid=2",
                ] {
                    denied(&mut c, sql, "retained").await;
                }
                // Historical dedupe decisions do not pin expiring native2 rows.
                exec(&mut c,"DELETE FROM native_function_event_dedupe; INSERT INTO native_function_event_dedupe VALUES('a','w','child','generated',zeroblob(16),300,400)").await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                super::validate_storage(&mut tx).await.unwrap();
                tx.commit().await.unwrap();
                let guard: String = sqlx::query_scalar(
                    "SELECT sql FROM sqlite_master WHERE name='native_terminal_event_update'",
                )
                .fetch_one(&mut *c)
                .await
                .unwrap();
                exec(&mut c,"DROP TRIGGER native_terminal_event_update; UPDATE events SET event_data='corrupt restored-schema data' WHERE rowid=1").await;
                exec(&mut c, &guard).await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                assert!(super::validate_storage(&mut tx).await.is_err());
                tx.rollback().await.unwrap();
                exec(&mut c,"DROP TRIGGER native_terminal_event_update; UPDATE events SET event_data=' {\"x\": 1e0} ' WHERE rowid=1").await;
                exec(&mut c, &guard).await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                super::validate_storage(&mut tx).await.unwrap();
                tx.commit().await.unwrap();
                let finish_guard: String = sqlx::query_scalar(
                    "SELECT sql FROM sqlite_master WHERE name='native_terminal_finish_insert'",
                )
                .fetch_one(&mut *c)
                .await
                .unwrap();
                exec(&mut c,"DROP TRIGGER native_terminal_finish_insert; INSERT INTO function_finishes SELECT * FROM function_finishes WHERE rowid=1").await;
                exec(&mut c, &finish_guard).await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                assert!(super::validate_storage(&mut tx).await.is_err());
                tx.rollback().await.unwrap();
                drop(c);
                pool.close().await;
            }
        }
    }

    #[tokio::test]
    async fn opaque_legacy_inventory_and_fresh_unsealed_are_not_empty_dependency_sets() {
        for foreign in [false, true] {
            for recursive in [false, true] {
                let (_dir, pool) = db(false, foreign, recursive).await;
                let mut c = pool.acquire().await.unwrap();
                exec(&mut c,&format!("INSERT INTO events(rowid,event_id,event_name,event_ts) VALUES(1,'old','old','old'); INSERT INTO native_finalizations(rowid,run_id,payload,match_evidence,reconciled_at) VALUES(7,{RUN},'opaque bytes','malformed evidence','legacy marker')")).await;
                let original: (String, String, String) = sqlx::query_as(
                    "SELECT payload,match_evidence,reconciled_at FROM native_finalizations",
                )
                .fetch_one(&mut *c)
                .await
                .unwrap();
                // Baseline control: native4 silently erases opaque unknown event data.
                exec(&mut c,"BEGIN; INSERT OR REPLACE INTO events(rowid,event_id,event_name,event_ts) VALUES(1,'lost','lost','lost')").await;
                assert_eq!(
                    sqlx::query_scalar::<_, String>("SELECT event_id FROM events")
                        .fetch_one(&mut *c)
                        .await
                        .unwrap(),
                    "lost"
                );
                exec(&mut c, "ROLLBACK").await;
                exec(&mut c, FIVE).await;
                assert_eq!(
                    sqlx::query_as::<_, (String, String, String)>(
                        "SELECT payload,match_evidence,reconciled_at FROM native_finalizations"
                    )
                    .fetch_one(&mut *c)
                    .await
                    .unwrap(),
                    original
                );
                denied(&mut c, "DELETE FROM events", "event must").await;
                denied(&mut c,"INSERT OR REPLACE INTO events(rowid,event_id,event_name,event_ts) VALUES(1,'lost','lost','lost')","terminal").await;
                exec(&mut c,"INSERT INTO events(rowid,event_id,event_name,event_ts) VALUES(2,'fresh','fresh','fresh')").await;
                denied(
                    &mut c,
                    "UPDATE OR REPLACE events SET rowid=1 WHERE rowid=2",
                    "event identity",
                )
                .await;
                exec(&mut c,"INSERT OR IGNORE INTO native_finalizations SELECT run_id,payload,created_at,reconciled_at,match_evidence FROM native_finalizations").await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                super::validate_storage(&mut tx).await.unwrap();
                tx.commit().await.unwrap();
                exec(&mut c,&format!("INSERT INTO native_finalizations(run_id,payload) VALUES({CHILD},'fresh opaque')")).await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                assert!(
                    super::validate_storage(&mut tx)
                        .await
                        .unwrap_err()
                        .contains("offline repair")
                );
                tx.rollback().await.unwrap();
                denied(
                    &mut c,
                    "UPDATE native_finalizations SET match_evidence='{}' WHERE rowid<>7",
                    "retention seal",
                )
                .await;
                // A partial backfill cannot pass readiness even with unchanged schema.
                exec(&mut c,"DROP TRIGGER native_terminal_inventory_delete; DELETE FROM native_terminal_inventory WHERE kind='event' AND target_rowid=1").await;
                let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
                assert!(super::validate_storage(&mut tx).await.is_err());
                tx.rollback().await.unwrap();
                drop(c);
                pool.close().await;
            }
        }
    }
    #[tokio::test]
    async fn true_native_four_append_preserves_nonempty_obligations_and_both_ledgers() {
        use native_step_state::operation::{StorageEnvelopeV1, StoredOperation};
        for state in ["pending", "proven", "halted", "superseded"] {
            let (_dir, pool) = db(false, true, false).await;
            let mut c = pool.acquire().await.unwrap();
            exec(&mut c,"CREATE TABLE goose_db_version (id INTEGER PRIMARY KEY AUTOINCREMENT,version_id INTEGER NOT NULL,is_applied INTEGER NOT NULL,tstamp TIMESTAMP DEFAULT (datetime('now'))); INSERT INTO goose_db_version(version_id,is_applied) VALUES(0,1),(1,1),(2,1),(3,1),(4,1),(5,1); CREATE TABLE native_schema_version(version INTEGER PRIMARY KEY NOT NULL,applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP); INSERT INTO native_schema_version(version) VALUES(1),(2),(3),(4)").await;
            let mut e: StorageEnvelopeV1 = serde_json::from_slice(include_bytes!(
                "../../native-step-state/tests/fixtures/operation-storage-v1.json"
            ))
            .unwrap();
            let source = native_step_state::schedule::ScheduleSourceV1::from_bytes(
                e.source.source_payload.as_bytes(),
            )
            .unwrap();
            let prepared =
                native_step_state::schedule::prepare(&source, 1_700_000_000_000).unwrap();
            e.source.schedule_sha256 = prepared.digest().to_owned();
            let op = StoredOperation::new(e.clone()).unwrap();
            let event = [1, 139, 207, 229, 104, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2];
            sqlx::query("INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id) VALUES(?,?,1,?,?)").bind(e.source.run_id.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).bind(&source.identity.env_id).execute(&mut *c).await.unwrap();
            sqlx::query("INSERT INTO native_run_status(run_id,function_id,event_internal_id,status,blocked_reason) VALUES(?,?,?,'queued','retained diagnostic')").bind(e.source.run_id.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).execute(&mut *c).await.unwrap();
            sqlx::query("INSERT INTO native_outbox(id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256,attempts,claim_token,claim_until_ms,had_unknown) VALUES(1,?,?,'retained','schedule_run',?,?,?,7,'retained claim',1800000000000,1)").bind(&source.identity.account_id).bind(&source.identity.env_id).bind(&e.source.source_payload).bind(std::str::from_utf8(prepared.as_bytes()).unwrap()).bind(prepared.digest()).execute(&mut *c).await.unwrap();
            let insert = "INSERT INTO native_operation_intents(operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms,supersedes) VALUES(?,'claim',?,'schedule','1',1,?,?,?,?,?)";
            sqlx::query(insert)
                .bind(&e.operation_id)
                .bind(e.source.run_id.as_slice())
                .bind(&e.source.schedule_sha256)
                .bind(op.as_bytes())
                .bind(op.sha256())
                .bind(e.send_deadline_ms)
                .bind(None::<String>)
                .execute(&mut *c)
                .await
                .unwrap();
            // Opaque operation evidence is storage fixture data, never native proof.
            if state == "halted" {
                exec(&mut c,"UPDATE native_operation_intents SET state='halted',revision=1,recovery_halt='retained halt'").await;
            } else if state != "pending" {
                exec(&mut c,&format!("UPDATE native_operation_intents SET state='{state}',revision=1,evidence=x'0001ff'")).await;
            }
            if state == "superseded" {
                let old = e.operation_id.clone();
                e.operation_id = "00000000-0000-4000-8000-000000000002".to_owned();
                e.send_deadline_ms += 10_000;
                let successor = StoredOperation::new(e.clone()).unwrap();
                sqlx::query(insert)
                    .bind(&e.operation_id)
                    .bind(e.source.run_id.as_slice())
                    .bind(&e.source.schedule_sha256)
                    .bind(successor.as_bytes())
                    .bind(successor.sha256())
                    .bind(e.send_deadline_ms)
                    .bind(old)
                    .execute(&mut *c)
                    .await
                    .unwrap();
            }
            exec(&mut c,"INSERT INTO native_finalizations(rowid,run_id,payload,match_evidence,reconciled_at) VALUES(17,zeroblob(16),'opaque'||char(0)||'exact terminal bytes','opaque historical evidence','historical marker')").await;
            exec(&mut c,"INSERT INTO events(rowid,internal_id,event_id,event_name,event_ts) VALUES(7,zeroblob(16),'retained','retained','raw time'); INSERT INTO native_function_event_dedupe VALUES('a','w','retained','retained',zeroblob(16),100,200); INSERT INTO native_recovery_blocks VALUES('retained resource','retained reason','raw created')").await;
            let tables = [
                "events",
                "native_function_event_dedupe",
                "native_recovery_blocks",
                "native_outbox",
                "native_run_status",
                "native_finalizations",
                "native_operation_intents",
                "function_runs",
                "goose_db_version",
            ];
            let mut preserved = vec![];
            for table in tables {
                let names: Vec<String> =
                    sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
                        .bind(table)
                        .fetch_all(&mut *c)
                        .await
                        .unwrap();
                let cols = names
                    .iter()
                    .map(|n| format!("json_array(typeof(\"{n}\"),hex(CAST(\"{n}\" AS BLOB)))"))
                    .collect::<Vec<_>>()
                    .join(",");
                let query =
                    format!("SELECT json_array(quote(rowid),{cols}) FROM {table} ORDER BY rowid");
                let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query.clone()))
                    .fetch_all(&mut *c)
                    .await
                    .unwrap();
                preserved.push((query, rows));
            }
            let schema:Vec<(String,String)>=sqlx::query_as("SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY name").fetch_all(&mut *c).await.unwrap();
            let ledger: Vec<(i64, String)> = sqlx::query_as(
                "SELECT version,applied_at FROM native_schema_version ORDER BY version",
            )
            .fetch_all(&mut *c)
            .await
            .unwrap();
            drop(c);
            crate::migrations::migrate(&pool).await.unwrap();
            if state != "proven" {
                assert!(matches!(
                    crate::operation_store::pending_operations(&pool).await,
                    Err(crate::operation_store::StoreError::InvalidSnapshot)
                ));
            }
            let mut c = pool.acquire().await.unwrap();
            for (query, rows) in preserved {
                assert_eq!(
                    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(query))
                        .fetch_all(&mut *c)
                        .await
                        .unwrap(),
                    rows,
                    "{state}"
                );
            }
            for (name, sql) in schema {
                // Migration 17 rebuilds this table solely to raise the
                // operation envelope limit for large Go run state.
                let expected_sql = if name == "native_operation_intents" {
                    sql.replace(
                        "CREATE TABLE native_operation_intents",
                        "CREATE TABLE \"native_operation_intents\"",
                    )
                    .replace(
                        "length(operation_payload) BETWEEN 1 AND 4194304",
                        "length(operation_payload) BETWEEN 1 AND 180355072",
                    )
                } else if name == "history" {
                    // Native migration 24 appends nullable idempotency and tenant
                    // columns. Existing legacy history rows remain unchanged.
                    sql.replace(
                        "step_type VARCHAR)",
                        "step_type VARCHAR, operation_key TEXT, account_id TEXT, workspace_id TEXT)",
                    )
                } else {
                    sql
                };
                assert_eq!(
                    sqlx::query_scalar::<_, String>("SELECT sql FROM sqlite_master WHERE name=?")
                        .bind(name)
                        .fetch_one(&mut *c)
                        .await
                        .unwrap(),
                    expected_sql
                );
            }
            let after: Vec<(i64, String)> = sqlx::query_as(
                "SELECT version,applied_at FROM native_schema_version ORDER BY version",
            )
            .fetch_all(&mut *c)
            .await
            .unwrap();
            assert_eq!(&after[..4], ledger);
            assert_eq!(after[4].0, 5);
            assert_eq!(sqlx::query_as::<_,(i64,i64)>("SELECT receipt_rowid,legacy_unknown FROM native_terminal_anchors WHERE run_id=zeroblob(16)").fetch_one(&mut *c).await.unwrap(),(17,1));
            drop(c);
            crate::migrations::migrate(&pool).await.unwrap();
            pool.close().await;
        }
    }
    #[tokio::test]
    async fn legacy_unknown_allows_a_fresh_complete_sql_transaction_and_t4() {
        let (_dir, pool) = db(false, false, false).await;
        let mut c = pool.acquire().await.unwrap();
        exec(&mut c,"INSERT INTO events(rowid,event_id,event_name,event_ts) VALUES(90,'unknown','unknown','raw'); INSERT INTO native_finalizations(rowid,run_id,payload,match_evidence) VALUES(90,zeroblob(16),'legacy opaque','legacy malformed')").await;
        exec(&mut c, FIVE).await;
        exec(&mut c, "BEGIN IMMEDIATE").await;
        let e = fixture(&mut c, false).await;
        seal(&mut c, &e).await.unwrap();
        exec(&mut c, "COMMIT").await;
        exec(&mut c,&format!("INSERT OR IGNORE INTO native_run_status(run_id,function_id,event_internal_id,status) VALUES({RUN},'ignored',{EVENT},'queued'); UPDATE native_run_status SET blocked_reason='ordinary diagnostic',rowid=40 WHERE run_id={RUN}; UPDATE native_outbox SET attempts=attempts+1 WHERE id=1; UPDATE native_finalizations SET reconciled_at='once' WHERE run_id={RUN}")).await;
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        super::validate_storage(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
        denied(&mut c, "DELETE FROM events WHERE rowid=90", "event must").await;
        // An explicitly rolled-back multi-statement transaction cannot leave
        // first-statement diagnostic/projection changes behind.
        let before = bytes(&mut c).await;
        let mut tx = c.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("UPDATE native_outbox SET attempts=attempts+1")
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(
            sqlx::query("DELETE FROM events WHERE rowid=90")
                .execute(&mut *tx)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        assert_eq!(bytes(&mut c).await, before);
        drop(c);
        pool.close().await;
    }
}
