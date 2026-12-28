use super::*;

const FIXTURES: &str = include_str!("../../../../scripts/registration_compat/fixtures.json");

#[derive(serde::Deserialize)]
struct Raw {
    request: Option<Box<RawValue>>,
}

/// Go's marshaled `inngest.Function` as this service stores it: `id` and `fv`
/// are set when the function is persisted, enum names are lower case, and
/// options without any content are left out.
fn stored(mut function: Value) -> Value {
    let config = function.as_object_mut().unwrap();
    config.remove("id");
    config.remove("fv");
    if let Some(limits) = config.get_mut("concurrency").and_then(Value::as_array_mut) {
        for limit in limits {
            let limit = limit.as_object_mut().unwrap();
            let scope = limit["scope"].as_str().unwrap().to_lowercase();
            limit.insert("scope".into(), json!(scope));
            if limit["hash"] == "" {
                limit.remove("hash");
            }
        }
    }
    if config["triggers"].is_null() {
        config["triggers"] = json!([]);
    }
    config.retain(|_, value| {
        !value.is_null() && *value != json!({}) && *value != json!({"run": null})
    });
    function
}

#[test]
fn registration_matches_the_go_fixtures() {
    let fixtures: Value = serde_json::from_str(FIXTURES).unwrap();
    let mut failures = Vec::new();
    // The requests as written: field order and repeated fields matter to Go.
    let requests: Vec<Raw> = serde_json::from_str(FIXTURES).unwrap();
    for (case, raw) in fixtures.as_array().unwrap().iter().zip(requests) {
        let label = case["label"].as_str().unwrap();
        let body = case["body"].as_str().map_or_else(
            || raw.request.expect("a request or a body").get().to_owned(),
            str::to_owned,
        );
        let parsed = parse(body.as_bytes());
        let mut check = |what: &str, ours: Value, go: Value| {
            if ours != go {
                failures.push(format!("{label}: {what}: {ours} != Go {go}"));
            }
        };
        // A request that decodes but has an invalid function is refused too.
        let parsed = match parsed {
            Ok(parsed) => match parsed.functions {
                Ok(ref functions) => Ok((parsed.app_name, parsed.url, functions.clone())),
                Err(errors) => Err((errors.len(), format!("{errors:?}"))),
            },
            Err(rejection) => Err((0, format!("{rejection:?}"))),
        };
        match (parsed, case["go_error"].as_str()) {
            (Ok((app_name, url, functions)), None) => {
                check("app name", json!(app_name), case["app_name"].clone());
                check(
                    "app URL",
                    json!(url),
                    case.get("app_url").cloned().unwrap_or_else(|| json!("")),
                );
                let go = case["functions"].as_array().cloned().unwrap_or_default();
                check("functions", json!(functions.len()), json!(go.len()));
                for (function, go) in functions.iter().zip(go) {
                    check("id", json!(function.id), go["id"].clone());
                    check("config", Value::Object(function.config.clone()), stored(go));
                }
            }
            (Err((count, _)), Some(_)) => {
                if let Some(errors) = case["errors"].as_u64() {
                    check("error count", json!(count), json!(errors));
                }
            }
            (Ok(_), Some(error)) => failures.push(format!("{label}: accepted; Go: {error}")),
            (Err((_, rejection)), None) => {
                failures.push(format!("{label}: refused: {rejection}; Go accepts"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn direct_mode_accepts_function_and_step_constraints_without_changing_legacy_validation() {
    let request = json!({
        "v": "1",
        "url": "http://localhost:3000/api/inngest",
        "sdk": "js:v3.0.0",
        "appName": "direct-concurrency-app",
        "functions": [{
            "id": "direct-concurrency-function",
            "name": "Direct concurrency function",
            "triggers": [{"event": "example/event"}],
            "concurrency": {
                "fn": [{"limit": 2, "key": "event.data.customer"}],
                "step": []
            },
            "steps": {
                "step": {
                    "id": "step",
                    "name": "step",
                    "runtime": {"url": "http://localhost:3000/api/inngest"}
                }
            }
        }]
    });
    let body = serde_json::to_vec(&request).unwrap();
    let direct = parse_direct(&body).unwrap();
    let direct_function = direct.functions.unwrap().remove(0);
    assert_eq!(
        direct_function.config["concurrency"],
        json!({
            "fn": [{
                "limit": 2,
                "key": "event.data.customer",
                "id": crate::flow::xxhash36("event.data.customer")
            }]
        })
    );

    let legacy = parse(&body).unwrap();
    assert!(
        matches!(legacy.functions, Err(errors) if errors.iter().any(|e| e.contains("semaphores are not supported")))
    );

    let mut step_only = request.clone();
    step_only["functions"][0]["concurrency"] =
        json!({"step": [{"limit": 3, "key": "event.data.customer"}]});
    let parsed = parse_direct(&serde_json::to_vec(&step_only).unwrap()).unwrap();
    assert_eq!(
        parsed.functions.unwrap()[0].config["concurrency"],
        json!([{
            "limit": 3,
            "scope": "fn",
            "key": "event.data.customer",
            "hash": crate::flow::xxhash36("event.data.customer")
        }])
    );

    let mut combined = request.clone();
    combined["functions"][0]["concurrency"]["step"] =
        json!([{"limit": 3, "key": "event.data.customer"}]);
    let parsed = parse_direct(&serde_json::to_vec(&combined).unwrap()).unwrap();
    assert_eq!(
        parsed.functions.unwrap()[0].config["concurrency"]["step"][0]["limit"],
        json!(3)
    );

    let mut legacy_step = request.clone();
    legacy_step["functions"][0]["concurrency"] =
        json!([{"limit": 4, "scope": "env", "key": "event.data.customer"}]);
    let parsed = parse_direct(&serde_json::to_vec(&legacy_step).unwrap()).unwrap();
    assert_eq!(
        parsed.functions.unwrap()[0].config["concurrency"][0]["scope"],
        json!("env")
    );

    for unsupported in [
        json!({"fn": [{"limit": 0}]}),
        json!([{"limit": 1}, {"limit": 2}, {"limit": 3}]),
    ] {
        let mut unsupported_request = request.clone();
        unsupported_request["functions"][0]["concurrency"] = unsupported.clone();
        let body = serde_json::to_vec(&unsupported_request).unwrap();
        let direct = parse_direct(&body).unwrap();
        assert!(
            matches!(direct.functions, Err(errors) if !errors.is_empty()),
            "accepted unsupported direct concurrency: {unsupported}"
        );
    }
}
