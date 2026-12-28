//! Bounded generated operation sequences against real Valkey. The model keeps
//! Redis server time authoritative and separately checks the real takeover
//! scenario in `continuation::item_leases`.
use super::*;
use native_step_state::continuation::OrdinaryStepRun;
use proptest::{
    prelude::*,
    test_runner::{Config, RngSeed, TestCaseError, TestCaseResult, TestRunner},
};

#[derive(Clone, Debug)]
enum Action {
    Renew,
    Replay,
    StaleRenew,
    Reconnect,
    ScanExpired,
    Save,
}

struct Recorded {
    request: PreparedQueueOperation,
    result: OperationResult,
    receipt: String,
}

fn per_item_owner_fields(connection: &mut redis::Connection) -> Vec<String> {
    let fields: Vec<String> = connection.hkeys(key("native")).unwrap();
    fields
        .into_iter()
        .filter(|field| field.starts_with("o:"))
        .collect()
}

async fn refused(
    store: &Store,
    client: &mut QueueClient,
    prepared: Result<PreparedQueueOperation, PrepareError>,
) -> bool {
    match prepared {
        Err(_) => true,
        Ok(request) => !matches!(
            client.apply(&request, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ),
    }
}

fn receipt(store: &Store, request: &PreparedQueueOperation) -> String {
    store
        .connection()
        .hget(key("native"), format!("op:{}", request.id()))
        .unwrap()
}

fn record(
    store: &Store,
    request: PreparedQueueOperation,
    outcome: &QueueOutcome,
) -> Result<Recorded, TestCaseError> {
    let QueueOutcome::Applied(result) = outcome else {
        return Err(TestCaseError::fail(format!(
            "first operation result was not Applied: {outcome:?}"
        )));
    };
    Ok(Recorded {
        receipt: receipt(store, &request),
        request,
        result: result.clone(),
    })
}

fn assert_live_owner(store: &Store, owner: &OwnerLease) -> TestCaseResult {
    let mut connection = store.connection();
    let row = item(&mut connection, owner.item_id());
    let state: BTreeMap<String, String> = connection.hgetall(key("native")).unwrap();
    prop_assert_eq!(
        row["leaseID"].as_str(),
        Some(owner.state().lease.as_str()),
        "item lease must agree with the live owner"
    );
    prop_assert_eq!(
        state.get("cur").map(String::as_str),
        Some(owner.item_id()),
        "the main owner slot must name the leased item"
    );
    prop_assert_eq!(
        state.get("lease").map(String::as_str),
        Some(owner.state().lease.as_str()),
        "the main owner lease must agree with the queue item"
    );
    prop_assert!(
        per_item_owner_fields(&mut connection).is_empty(),
        "single-item lifecycle must not create parallel per-item owner slots"
    );
    Ok(())
}

fn assert_no_owner(store: &Store) -> TestCaseResult {
    let mut connection = store.connection();
    prop_assert!(
        per_item_owner_fields(&mut connection).is_empty(),
        "a completed step save must not leave a per-item owner slot"
    );
    Ok(())
}

async fn replay(store: &Store, client: &mut QueueClient, recorded: &Recorded) -> TestCaseResult {
    let mut connection = store.connection();
    let before = snap(&mut connection);
    let receipt_before = receipt(store, &recorded.request);
    prop_assert_eq!(receipt_before.as_str(), recorded.receipt.as_str());

    let outcome = client.apply(&recorded.request, &mut store.policy()).await;
    prop_assert_eq!(outcome, QueueOutcome::Already(recorded.result.clone()));

    let mut connection = store.connection();
    prop_assert_eq!(snap(&mut connection), before);
    let receipt_after = receipt(store, &recorded.request);
    prop_assert_eq!(receipt_after.as_str(), recorded.receipt.as_str());
    let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
    match inspector
        .inspect_operation(recorded.request.stored())
        .await
        .unwrap()
    {
        OperationInspection::Proven(proof) => {
            prop_assert_eq!(proof.operation().as_bytes(), recorded.request.as_bytes());
            prop_assert_eq!(proof.result(), &recorded.result);
        }
        other => {
            return Err(TestCaseError::fail(format!(
                "persisted receipt was not proven: {other:?}"
            )));
        }
    }
    Ok(())
}

async fn save_step(
    store: &Store,
    client: &mut QueueClient,
    owner: &OwnerLease,
    index: usize,
) -> Result<Recorded, TestCaseError> {
    let id = format!("r117-step-{index:02}");
    let request = client
        .prepare_continue(
            owner,
            OrdinaryStepRun {
                id: &id,
                raw_data: Some(br#"{"r117":true}"#),
                negotiated_request_version: 0,
                metadata_delta: 1,
            },
        )
        .await
        .map_err(|error| TestCaseError::fail(format!("prepare step save: {error:?}")))?;
    let outcome = client.apply(&request, &mut store.policy()).await;
    let saved = record(store, request, &outcome)?;
    prop_assert!(
        saved.request.owner(&outcome).is_none(),
        "saving a step must release the predecessor owner"
    );
    assert_no_owner(store)?;
    Ok(saved)
}

fn run_sequence(actions: Vec<Action>) -> TestCaseResult {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (claim_request, claim_outcome, initial_owner) = claim(&store, &mut client).await;
        let claim_record = record(&store, claim_request, &claim_outcome)?;
        replay(&store, &mut client, &claim_record).await?;
        let mut stale_owners = Vec::new();
        let mut owner = initial_owner;
        let start = client.prepare_mark_started(&owner).await.unwrap();
        let started = client.apply(&start, &mut store.policy()).await;
        owner = start.owner(&started).ok_or_else(|| {
            TestCaseError::fail(format!("start did not preserve owner: {started:?}"))
        })?;
        let mut last = record(&store, start, &started)?;
        assert_live_owner(&store, &owner)?;
        let mut step_index = 0;

        for action in actions {
            match action {
                Action::Renew => {
                    let old_owner = owner.clone();
                    let request = client.prepare_renew(&owner).await.map_err(|error| {
                        TestCaseError::fail(format!("prepare renew: {error:?}"))
                    })?;
                    let outcome = client.apply(&request, &mut store.policy()).await;
                    owner = request.owner(&outcome).ok_or_else(|| {
                        TestCaseError::fail(format!("renew lost owner: {outcome:?}"))
                    })?;
                    stale_owners.push(old_owner);
                    last = record(&store, request, &outcome)?;
                    assert_live_owner(&store, &owner)?;
                }
                Action::Replay => replay(&store, &mut client, &last).await?,
                Action::StaleRenew => {
                    if let Some(stale) = stale_owners.last() {
                        let before = snap(&mut store.connection());
                        let prepared = client.prepare_renew(stale).await;
                        prop_assert!(
                            refused(&store, &mut client, prepared).await,
                            "a stale owner must not renew"
                        );
                        prop_assert_eq!(snap(&mut store.connection()), before);
                        assert_live_owner(&store, &owner)?;
                    }
                }
                Action::Reconnect => {
                    drop(client);
                    client = QueueClient::connect(&store.config).await.unwrap();
                    replay(&store, &mut client, &last).await?;
                    assert_live_owner(&store, &owner)?;
                }
                Action::ScanExpired => {
                    prop_assert!(
                        client.scan(ScanMode::Expired).await.unwrap().is_empty(),
                        "a current owner must not be scavenged"
                    );
                    assert_live_owner(&store, &owner)?;
                }
                Action::Save => {
                    stale_owners.push(owner.clone());
                    let saved = save_step(&store, &mut client, &owner, step_index).await?;
                    step_index += 1;
                    replay(&store, &mut client, &saved).await?;
                    let (request, outcome, next_owner) = claim(&store, &mut client).await;
                    owner = next_owner;
                    last = record(&store, request, &outcome)?;
                    assert_live_owner(&store, &owner)?;
                }
            }
        }

        stale_owners.push(owner.clone());
        let saved = save_step(&store, &mut client, &owner, step_index).await?;
        replay(&store, &mut client, &saved).await?;
        assert_no_owner(&store)?;
        Ok(())
    })
}

#[test]
fn generated_owner_sequences_preserve_single_owner_and_receipt_replay() {
    let generated = prop::collection::vec(
        prop_oneof![
            Just(Action::Renew),
            Just(Action::Replay),
            Just(Action::StaleRenew),
            Just(Action::Reconnect),
            Just(Action::ScanExpired),
            Just(Action::Save),
        ],
        0..8,
    )
    .prop_map(|mut actions| {
        actions.insert(0, Action::Renew);
        actions
    });
    let mut runner = TestRunner::new(Config {
        cases: 16,
        max_shrink_iters: 32,
        rng_seed: RngSeed::Fixed(0x117_5eed),
        failure_persistence: None,
        ..Config::default()
    });
    runner
        .run(&generated, run_sequence)
        .expect("generated queue ownership sequence failed");
}
