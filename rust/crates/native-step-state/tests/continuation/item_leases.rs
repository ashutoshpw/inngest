//! Per-item leases. Go queue Lease/ExtendLease/Requeue/Dequeue address one
//! queue item by its ID, so the steps of one parallel batch hold independent
//! leases; SaveStep/SavePending decide the single discovery atomically.
use super::*;
use native_step_state::terminal::*;

/// Plans steps `a` and `b` from the started run's discovery item and returns
/// the record's `cur` (the released predecessor).
async fn plan_ab(store: &Store, client: &mut QueueClient) -> String {
    let (_, owner) = started(store, client).await;
    let steps = [
        PlanStep {
            id: "a",
            wake: PlanWake::Run,
        },
        PlanStep {
            id: "b",
            wake: PlanWake::Run,
        },
    ];
    let request = client
        .prepare_plan_continue(
            &owner,
            PlanBatch {
                steps: &steps,
                parent_outgoing: "",
                negotiated_request_version: 2,
            },
        )
        .await
        .unwrap();
    let outcome = client.apply(&request, &mut store.policy()).await;
    assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
    owner.state().cur.clone()
}

/// Claims every ready item; returns the owners keyed by planned step id.
async fn claim_all(store: &Store, client: &mut QueueClient) -> BTreeMap<String, OwnerLease> {
    let mut c = store.connection();
    let mut owners = BTreeMap::new();
    for candidate in client.scan(ScanMode::Ready).await.unwrap() {
        let claim = prepared_claim(candidate, store, client).await;
        let outcome = client.apply(&claim, &mut store.policy()).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
        let owner = claim.owner(&outcome).unwrap();
        let step = item(&mut c, owner.item_id())["data"]["payload"]["edge"]["gen"]
            .as_str()
            .unwrap()
            .to_owned();
        owners.insert(step, owner);
    }
    owners
}

async fn renew(store: &Store, client: &mut QueueClient, owner: &OwnerLease) -> OwnerLease {
    let request = client.prepare_renew(owner).await.unwrap();
    let outcome = client.apply(&request, &mut store.policy()).await;
    assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
    request.owner(&outcome).unwrap()
}

async fn save(
    store: &Store,
    client: &mut QueueClient,
    owner: &OwnerLease,
    step: &str,
) -> OperationResult {
    let request = client
        .prepare_continue(owner, facts(step, br#""done""#))
        .await
        .unwrap();
    match client.apply(&request, &mut store.policy()).await {
        QueueOutcome::Applied(result) => result,
        outcome => panic!("{outcome:?}"),
    }
}

/// A lease that is no longer current is refused at prepare or at apply, and
/// never applies.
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

fn item_lease_fields(c: &mut redis::Connection) -> Vec<String> {
    let fields: Vec<String> = c.hkeys(key("native")).unwrap();
    fields.into_iter().filter(|f| f.starts_with("o:")).collect()
}

#[test]
fn steps_of_a_batch_hold_independent_leases_and_discover_once() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let predecessor = plan_ab(&store, &mut client).await;
        let mut c = store.connection();
        // Both steps are leased at the same time, each under its own lease.
        let owners = claim_all(&store, &mut client).await;
        assert_eq!(owners.len(), 2);
        let (a, b) = (&owners["a"], &owners["b"]);
        assert_ne!(a.state().lease, b.state().lease);
        assert_eq!(a.state().cur, a.item_id());
        assert_eq!(b.state().cur, b.item_id());
        assert_eq!(item_lease_fields(&mut c).len(), 2);
        // The record's own lease is untouched: it stays with the predecessor.
        assert_eq!(
            c.hget::<_, _, String>(key("native"), "cur").unwrap(),
            predecessor
        );
        assert_eq!(c.hget::<_, _, String>(key("native"), "exp").unwrap(), "0");
        // Renewing one does not disturb the other.
        let a = renew(&store, &mut client, a).await;
        let b = renew(&store, &mut client, b).await;
        assert!(client.scan(ScanMode::Ready).await.unwrap().is_empty());

        // The first save leaves the other step pending: no discovery.
        let first = save(&store, &mut client, &b, "b").await;
        let continuation = first.continuation.as_ref().unwrap();
        assert_eq!(continuation.successor, "pending");
        assert_eq!(item_lease_fields(&mut c), [format!("o:{}", a.item_id())]);
        assert!(client.scan(ScanMode::Ready).await.unwrap().is_empty());
        // The released step cannot be renewed again.
        let stale = client.prepare_renew(&b).await;
        assert!(refused(&store, &mut client, stale).await);

        // The last save enqueues the single discovery and moves the record.
        let last = save(&store, &mut client, &a, "a").await;
        assert_eq!(last.continuation.as_ref().unwrap().successor, "new");
        assert!(item_lease_fields(&mut c).is_empty());
        assert_eq!(
            c.hget::<_, _, String>(key("native"), "cur").unwrap(),
            last.state.cur
        );
        assert_eq!(c.scard::<_, usize>(state_key("pending")).unwrap(), 0);
        assert_eq!(c.hlen::<_, usize>(key("items")).unwrap(), 1);
        assert_eq!(c.zcard::<_, usize>(key("run_index")).unwrap(), 1);
        // The discovery is an ordinary next item: claimable once.
        let (_, _, discovery) = claim(&store, &mut client).await;
        assert_eq!(discovery.item_id(), last.state.cur);
    });
}

#[test]
fn expired_item_lease_is_scavenged_while_its_sibling_keeps_running() {
    // Go: the scavenger requeues an item whose lease expired; the other items
    // of the run are unaffected and keep their leases.
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        plan_ab(&store, &mut client).await;
        let owners = claim_all(&store, &mut client).await;
        let (a, mut b) = (owners["a"].clone(), owners["b"].clone());
        // Let a's lease lapse while b keeps renewing its own.
        let mut clock = client.server_time_ms().await.unwrap();
        while clock <= a.state().exp {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            b = renew(&store, &mut client, &b).await;
            clock = client.server_time_ms().await.unwrap();
        }
        let expired = client.scan(ScanMode::Expired).await.unwrap();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].item_id(), a.item_id());
        let scavenge = prepared_scavenge(expired[0].clone(), &store, &mut client).await;
        let outcome = client.apply(&scavenge, &mut store.policy()).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
        // The old lease of a is gone; b still holds and renews its lease.
        let stale = client.prepare_renew(&a).await;
        assert!(refused(&store, &mut client, stale).await);
        let b = renew(&store, &mut client, &b).await;
        // a is ready again and re-leased under a new epoch of its own.
        let again = claim_all(&store, &mut client).await;
        let a2 = &again["a"];
        assert_eq!(a2.item_id(), a.item_id());
        assert!(a2.state().epoch > a.state().epoch);
        let first = save(&store, &mut client, &b, "b").await;
        assert_eq!(first.continuation.as_ref().unwrap().successor, "pending");
        let last = save(&store, &mut client, a2, "a").await;
        assert_eq!(last.continuation.as_ref().unwrap().successor, "new");
        let mut c = store.connection();
        assert!(item_lease_fields(&mut c).is_empty());
        assert_eq!(c.hlen::<_, usize>(key("items")).unwrap(), 1);
    });
}

#[test]
fn run_ending_from_one_step_leaves_its_leased_sibling_stale() {
    // Go: a step whose result ends the run finalizes it; a sibling still
    // executing cannot save or renew afterwards.
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let w = seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        plan_ab(&store, &mut client).await;
        let owners = claim_all(&store, &mut client).await;
        let (a, b) = (&owners["a"], &owners["b"]);
        let source = client.prepare_renew(a).await.unwrap();
        let binding = TerminalBinding::from_data(
            source.stored().envelope().source.clone(),
            w.metadata()["id"].clone(),
        )
        .unwrap();
        let payload = TerminalPayload::new(
            &binding,
            TerminalInputV1 {
                status: TerminalStatus::Completed,
                finished_at_ms: 1700000001000,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Empty,
                error_json: None,
                pinned_ids: vec![PinnedEventIdentityV1 {
                    external_id: "01HF7YATZ8000000000000001A".into(),
                    internal_id: "01HF7YATZ8000000000000001B".into(),
                }],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();
        let terminal = client.prepare_terminal(a, &payload).await.unwrap();
        let outcome = client.apply(&terminal, &mut store.policy()).await;
        let QueueOutcome::Applied(result) = &outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(result.state.phase, "finalizing");
        let mut c = store.connection();
        // The failing step's lease now owns the record.
        assert_eq!(
            c.hget::<_, _, String>(key("native"), "cur").unwrap(),
            a.item_id()
        );
        assert_eq!(
            c.hget::<_, _, String>(key("native"), "lease").unwrap(),
            a.state().lease
        );
        assert_eq!(item_lease_fields(&mut c), [format!("o:{}", b.item_id())]);
        // The sibling's renew and save are refused without effects.
        let before = snap(&mut c);
        let renew = client.prepare_renew(b).await;
        assert!(refused(&store, &mut client, renew).await);
        let late = client.prepare_continue(b, facts("b", br#""late""#)).await;
        assert!(refused(&store, &mut client, late).await);
        assert!(!client.authorize_http(b, &mut store.policy()).await.unwrap());
        assert_eq!(before, snap(&mut c));
    });
}
