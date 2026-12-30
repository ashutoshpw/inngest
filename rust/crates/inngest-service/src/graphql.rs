//! The first slice of Go's `pkg/coreapi` GraphQL API: app and function reads.
use async_graphql::{
    Context, ContextSelectionSet, EmptySubscription, Enum, Error, ID, InputObject, InputValueError,
    InputValueResult, Object, OutputType, Positioned, Request, Scalar, ScalarType, Schema,
    ServerResult, Union, Value,
    http::{GraphQLPlaygroundConfig, parse_query_string, playground_source},
};
use axum::{
    body::to_bytes,
    extract::State,
    http::{Method, StatusCode, header},
    response::{Html, IntoResponse, Response as HttpResponse},
};
use base64::Engine as _;
use cel::{Context as CelContext, Program as CelProgram, Value as CelValue};
use chrono::{DateTime, NaiveDateTime, SecondsFormat, Utc};
use native_step_state::queue_store::QueueKeys;
use redis::aio::MultiplexedConnection;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool, sqlite::SqliteRow};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    sync::Arc,
    time::Duration,
};
use ulid::Ulid;
use uuid::Uuid;

use crate::AppState;

const MAX_QUERY_DEPTH: usize = 12;
const MAX_QUERY_COMPLEXITY: usize = 512;
const MAX_REQUEST_BYTES: usize = 1_048_576;
const MAX_EVENTS: i32 = 51;
const DEFAULT_EVENT_PAGE_SIZE: i32 = 40;

pub(crate) type GraphSchema = Schema<QueryRoot, MutationRoot, EmptySubscription>;

pub(crate) fn schema(db: SqlitePool) -> GraphSchema {
    schema_with_limits(db, MAX_QUERY_DEPTH, MAX_QUERY_COMPLEXITY)
}

fn schema_with_limits(db: SqlitePool, max_depth: usize, max_complexity: usize) -> GraphSchema {
    Schema::build(QueryRoot, MutationRoot, EmptySubscription)
        .data(db)
        .limit_depth(max_depth)
        .limit_complexity(max_complexity)
        .finish()
}

pub(crate) async fn handle(
    State(state): State<AppState>,
    request: axum::extract::Request,
) -> HttpResponse {
    let graphql_request = if request.method() == Method::GET {
        request
            .uri()
            .query()
            .map(parse_query_string)
            .unwrap_or_else(|| Ok(Request::new(String::new())))
            .map_err(|_| StatusCode::BAD_REQUEST)
    } else if request.method() == Method::POST {
        read_post_request(request).await
    } else {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    };

    match graphql_request {
        Ok(mut graphql_request) => {
            // gqlgen sends an empty operationName for requests without an
            // explicit operation name; async-graphql treats that as a name.
            if graphql_request.operation_name.as_deref() == Some("") {
                graphql_request.operation_name = None;
            }
            let queue_keys = state
                .direct_keyspace
                .as_ref()
                .map_or_else(QueueKeys::default, |keyspace| keyspace.queue.clone());
            graphql_request = graphql_request.data(GraphqlRuntimeContext::new(
                state.valkey_config.clone(),
                queue_keys,
                state.direct_keyspace.is_some(),
                state.direct_keyspace.is_some(),
                state.server_kind(),
                state.signing_key(),
                state.connect_api.clone(),
            ));
            axum::Json(state.graphql.execute(graphql_request).await).into_response()
        }
        Err(status) => status.into_response(),
    }
}

async fn read_post_request(request: axum::extract::Request) -> Result<Request, StatusCode> {
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    if !content_type.is_empty()
        && !matches!(
            content_type.split(';').next().unwrap_or_default().trim(),
            "application/json" | "application/graphql-response+json"
        )
    {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let body = to_bytes(request.into_body(), MAX_REQUEST_BYTES)
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    serde_json::from_slice(&body).map_err(|_| StatusCode::BAD_REQUEST)
}

pub(crate) async fn playground() -> Html<String> {
    Html(playground_source(
        GraphQLPlaygroundConfig::new("/v0/gql").title("GraphQL playground"),
    ))
}

pub(crate) struct QueryRoot;

pub(crate) struct MutationRoot;

#[Object(name = "Mutation")]
impl MutationRoot {
    #[graphql(name = "createApp")]
    async fn create_app(
        &self,
        ctx: &Context<'_>,
        input: CreateAppInput,
    ) -> async_graphql::Result<App> {
        let runtime = ctx.data::<GraphqlRuntimeContext>()?;
        let db = ctx.data::<SqlitePool>()?;
        let (id, _) = crate::discovery::create_app(
            db,
            &input.url,
            runtime.server_kind,
            runtime.signing_key.as_str(),
        )
        .await
        .map_err(Error::new)?;
        load_app(db, &id)
            .await?
            .ok_or_else(|| Error::new("created app record unavailable"))
    }

    #[graphql(name = "invokeFunction")]
    #[expect(
        clippy::too_many_arguments,
        reason = "async-graphql injects Context for #[Object]; the receiver, context, and six SDL arguments preserve this resolver's GraphQL signature"
    )]
    async fn invoke_function(
        &self,
        ctx: &Context<'_>,
        data: Option<GraphqlMap>,
        function_slug: String,
        meta: Option<GraphqlMap>,
        user: Option<GraphqlMap>,
        #[graphql(name = "debugSessionID")] debug_session_id: Option<GraphqlUlid>,
        #[graphql(name = "debugRunID")] debug_run_id: Option<GraphqlUlid>,
    ) -> async_graphql::Result<Option<bool>> {
        let runtime = ctx.data::<GraphqlRuntimeContext>()?;
        if let Some(meta) = &meta {
            for key in meta.0.keys() {
                if key != "sessions" {
                    return Err(Error::new(format!("event meta {key:?} is not supported")));
                }
            }
            if let Some(sessions) = meta.0.get("sessions")
                && !sessions.is_null()
                && !sessions.is_object()
            {
                return Err(Error::new("event meta sessions must be an object"));
            }
        }
        let body = json!({
            "data": data.map_or_else(serde_json::Map::new, |data| data.0),
            "meta": meta.map_or_else(serde_json::Map::new, |meta| meta.0),
            "user": user.map_or_else(serde_json::Map::new, |user| user.0),
        })
        .to_string();
        let debug_session_id = debug_session_id
            .map(|id| Ulid::from_string(&id.0).map(|id| id.to_string()))
            .transpose()
            .map_err(|error| Error::new(format!("invalid debug session ID: {error}")))?;
        let debug_run_id = debug_run_id
            .map(|id| Ulid::from_string(&id.0).map(|id| id.to_string()))
            .transpose()
            .map_err(|error| Error::new(format!("invalid debug run ID: {error}")))?;
        crate::intake::invoke(
            ctx.data::<SqlitePool>()?,
            None,
            &function_slug,
            body.as_bytes(),
            runtime.allow_connect,
            debug_session_id.as_deref(),
            debug_run_id.as_deref(),
        )
        .await
        .map_err(|error| Error::new(error.message.into_owned()))?;
        Ok(Some(true))
    }

    #[graphql(name = "cancelRun")]
    async fn cancel_run(
        &self,
        ctx: &Context<'_>,
        #[graphql(name = "runID")] run_id: GraphqlUlid,
    ) -> async_graphql::Result<FunctionRun> {
        let runtime = ctx.data::<GraphqlRuntimeContext>()?;
        if !runtime.direct_mode {
            return Err(Error::new(
                "cancelRun is only supported for direct-worker runs",
            ));
        }
        let run_id = Ulid::from_string(&run_id.0)
            .map_err(|error| Error::new(format!("invalid run ID: {error}")))?;
        let run_id_text = run_id.to_string();
        let db = ctx.data::<SqlitePool>()?;
        let requested = crate::executor::direct_cancel::request_graphql_cancellation(
            db,
            &run_id_text,
            DEV_ACCOUNT_ID,
            DEV_WORKSPACE_ID,
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        .map_err(|error| Error::new(error.to_string()))?;
        let function_id = match &requested {
            crate::executor::direct_cancel::GraphqlCancelOutcome::AlreadyCancelled {
                function_id,
            } => {
                return load_direct_function_run(db, run_id, function_id)
                    .await?
                    .ok_or_else(|| Error::new("function run not found"));
            }
            crate::executor::direct_cancel::GraphqlCancelOutcome::Ended { .. } => {
                return Err(Error::new("cannot cancel an ended run"));
            }
            crate::executor::direct_cancel::GraphqlCancelOutcome::Requested {
                function_id, ..
            } => function_id.clone(),
        };
        if let crate::executor::direct_cancel::GraphqlCancelOutcome::Requested {
            function_id,
            account_id,
        } = requested
        {
            let mut connection = crate::valkey::data_connection(&runtime.valkey_config)
                .await
                .map_err(|error| Error::new(format!("cancel wake connection: {error}")))?;
            crate::executor::direct_cancel::wake_native_cancel(
                &mut connection,
                &runtime.queue_keys,
                &function_id,
                &account_id,
                &run_id_text,
            )
            .await
            .map_err(|error| Error::new(error.to_string()))?;
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let latest = load_direct_function_run(db, run_id, &function_id)
                .await?
                .ok_or_else(|| Error::new("function run not found"))?;
            if latest.status == Some(FunctionRunStatus::Cancelled)
                || tokio::time::Instant::now() >= deadline
            {
                return Ok(latest);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    #[graphql(name = "rerun")]
    async fn rerun(
        &self,
        ctx: &Context<'_>,
        #[graphql(name = "runID")] run_id: GraphqlUlid,
        from_step: Option<RerunFromStepInput>,
        #[graphql(name = "debugSessionID")] debug_session_id: Option<GraphqlUlid>,
        #[graphql(name = "debugRunID")] debug_run_id: Option<GraphqlUlid>,
    ) -> async_graphql::Result<GraphqlUlid> {
        let runtime = ctx.data::<GraphqlRuntimeContext>()?;
        if !runtime.direct_mode {
            return Err(Error::new("rerun is only supported for direct-worker runs"));
        }
        let run_id = Ulid::from_string(&run_id.0)
            .map_err(|error| Error::new(format!("invalid run ID: {error}")))?;
        let from_step_request = from_step
            .as_ref()
            .map(|from_step| crate::rerun::FromStepRequest {
                step_id: &from_step.step_id,
                input: from_step.input.as_ref().map(|input| input.0.as_str()),
            });
        let debug_session_id = debug_session_id.map(|id| id.0);
        let debug_run_id = debug_run_id.map(|id| id.0);
        let new_run_id = crate::rerun::schedule(
            ctx.data::<SqlitePool>()?,
            &run_id.to_string(),
            from_step_request,
            debug_session_id.as_deref(),
            debug_run_id.as_deref(),
        )
        .await
        .map_err(|error| Error::new(error.message.into_owned()))?;
        Ok(GraphqlUlid(new_run_id))
    }

    #[graphql(name = "updateApp")]
    async fn update_app(
        &self,
        ctx: &Context<'_>,
        input: UpdateAppInput,
    ) -> async_graphql::Result<App> {
        let id = Uuid::parse_str(&input.id).map_err(|error| Error::new(error.to_string()))?;
        let row = sqlx::query(
            "UPDATE apps SET url = ? WHERE id = ?
             RETURNING id, name, sdk_language, sdk_version, framework, url, checksum, error,
                       method, app_version, metadata",
        )
        .bind(input.url)
        .bind(id.to_string())
        .fetch_one(ctx.data::<SqlitePool>()?)
        .await?;
        app_from_row(row)
    }

    #[graphql(name = "deleteApp")]
    async fn delete_app(&self, ctx: &Context<'_>, id: String) -> async_graphql::Result<String> {
        let parsed = Uuid::parse_str(&id).map_err(|error| Error::new(error.to_string()))?;
        sqlx::query("UPDATE apps SET archived_at = datetime('now') WHERE id = ?")
            .bind(parsed.to_string())
            .execute(ctx.data::<SqlitePool>()?)
            .await?;
        Ok(id)
    }

    #[graphql(name = "deleteAppByName")]
    async fn delete_app_by_name(
        &self,
        ctx: &Context<'_>,
        name: String,
    ) -> async_graphql::Result<bool> {
        let db = ctx.data::<SqlitePool>()?;
        let app_id: Option<String> = sqlx::query_scalar(
            "SELECT id FROM apps WHERE archived_at IS NULL AND name = ? ORDER BY id ASC LIMIT 1",
        )
        .bind(name)
        .fetch_optional(db)
        .await?;
        let Some(app_id) = app_id else {
            return Ok(false);
        };
        sqlx::query("UPDATE apps SET archived_at = datetime('now') WHERE id = ?")
            .bind(app_id)
            .execute(db)
            .await?;
        Ok(true)
    }
}

#[derive(InputObject)]
struct CreateAppInput {
    url: String,
}

#[derive(InputObject)]
struct UpdateAppInput {
    id: String,
    url: String,
}

#[derive(InputObject)]
#[graphql(name = "RerunFromStepInput")]
struct RerunFromStepInput {
    #[graphql(name = "stepID")]
    step_id: String,
    input: Option<GraphqlBytes>,
}

#[Object(name = "Query")]
impl QueryRoot {
    #[graphql(name = "workerConnections")]
    async fn worker_connections(
        &self,
        ctx: &Context<'_>,
        #[graphql(default = 100)] first: i32,
        after: Option<String>,
        order_by: Vec<WorkerConnectionsOrderBy>,
        filter: WorkerConnectionsFilter,
    ) -> async_graphql::Result<WorkerConnectionsConnection> {
        load_worker_connections(ctx, first, after, order_by, filter).await
    }

    #[graphql(name = "workerConnection")]
    async fn worker_connection(
        &self,
        ctx: &Context<'_>,
        connection_id: GraphqlUlid,
    ) -> async_graphql::Result<Option<WorkerConnection>> {
        let runtime = ctx.data::<GraphqlRuntimeContext>()?;
        let api = runtime
            .connect_api
            .as_ref()
            .ok_or_else(|| Error::new("worker connection not found"))?;
        let env_id = Uuid::parse_str(DEV_WORKSPACE_ID)
            .map_err(|error| Error::new(format!("invalid dev environment ID: {error}")))?;
        let account_id = Uuid::parse_str(DEV_ACCOUNT_ID)
            .map_err(|error| Error::new(format!("invalid dev account ID: {error}")))?;
        let snapshots = api
            .worker_connections(account_id, env_id, &[])
            .await
            .map_err(Error::new)?;
        let snapshot = snapshots
            .into_iter()
            .find(|snapshot| snapshot.id == connection_id.0)
            .ok_or_else(|| Error::new("worker connection not found"))?;
        Ok(Some(WorkerConnection::new(snapshot)))
    }

    async fn stream(
        &self,
        ctx: &Context<'_>,
        query: StreamQuery,
    ) -> async_graphql::Result<Vec<StreamItem>> {
        load_stream(ctx.data::<SqlitePool>()?, query).await
    }

    async fn event(
        &self,
        ctx: &Context<'_>,
        query: EventQuery,
    ) -> async_graphql::Result<Option<Event>> {
        let _workspace_id = query.workspace_id;
        let id = Ulid::from_string(query.event_id.as_str())
            .map_err(|error| Error::new(format!("invalid event ID: {error}")))?;
        load_legacy_event(ctx.data::<SqlitePool>()?, id)
            .await
            .map(Some)
    }

    async fn events(
        &self,
        ctx: &Context<'_>,
        query: EventsQuery,
    ) -> async_graphql::Result<Option<Vec<Event>>> {
        let _ignored_workspace_and_cursor = (query.workspace_id, query.last_event_id);
        load_legacy_events(ctx.data::<SqlitePool>()?)
            .await
            .map(Some)
    }

    #[graphql(name = "eventV2")]
    async fn event_v2(&self, ctx: &Context<'_>, id: GraphqlUlid) -> async_graphql::Result<EventV2> {
        let db = ctx.data::<SqlitePool>()?;
        load_event(db, &id.0)
            .await?
            .ok_or_else(|| Error::new("event not found"))
    }

    #[graphql(name = "eventsV2")]
    async fn events_v2(
        &self,
        ctx: &Context<'_>,
        #[graphql(default = 40)] first: i32,
        after: Option<String>,
        filter: EventsFilter,
    ) -> async_graphql::Result<EventsConnection> {
        let db = ctx.data::<SqlitePool>()?;
        let page_size = if first > 0 && first <= MAX_EVENTS {
            first
        } else {
            DEFAULT_EVENT_PAGE_SIZE
        };
        let cursor = after
            .as_deref()
            .filter(|cursor| !cursor.is_empty())
            .map(decode_event_cursor)
            .transpose()?;
        let newest = filter.until.clone().unwrap_or(GraphqlTime(Utc::now()));
        let oldest_sql = sqlite_time(&filter.from_time.0);
        let newest_sql = sqlite_time(&newest.0);

        let mut query = QueryBuilder::<Sqlite>::new(
            "SELECT internal_id, workspace_id, source, source_id, received_at,
                    event_id, event_name, event_data, event_v, event_ts
             FROM events WHERE received_at >= ",
        );
        query
            .push_bind(oldest_sql.clone())
            .push(" AND received_at <= ")
            .push_bind(newest_sql.clone());
        append_event_filters(&mut query, &filter);
        if let Some(cursor) = &cursor {
            query
                .push(" AND internal_id < ")
                .push_bind(cursor.to_bytes().to_vec());
        }
        let rows = query
            .push(" ORDER BY internal_id DESC LIMIT ")
            .push_bind(page_size)
            .build()
            .fetch_all(db)
            .await?;
        let mut edges = Vec::with_capacity(rows.len());
        for row in rows {
            let event = event_from_row(row)?;
            let cursor = encode_event_cursor(&event.id.0)?;
            edges.push(EventsEdge {
                node: event,
                cursor,
            });
        }

        let mut count_query =
            QueryBuilder::<Sqlite>::new("SELECT COUNT(*) FROM events WHERE received_at >= ");
        count_query
            .push_bind(oldest_sql)
            .push(" AND received_at <= ")
            .push_bind(newest_sql);
        append_event_filters(&mut count_query, &filter);
        let total_count = count_query
            .build_query_scalar::<i64>()
            .fetch_one(db)
            .await?;

        let start_cursor = edges.first().map(|edge| edge.cursor.clone());
        let end_cursor = edges.last().map(|edge| edge.cursor.clone());
        let has_next_page = i32::try_from(edges.len()).unwrap_or(i32::MAX) == first;
        Ok(EventsConnection {
            edges,
            page_info: EventsPageInfo {
                has_next_page,
                has_previous_page: after.is_some(),
                start_cursor,
                end_cursor,
            },
            total_count: i32::try_from(total_count).unwrap_or(i32::MAX),
        })
    }

    async fn runs(
        &self,
        ctx: &Context<'_>,
        #[graphql(default = 100)] first: i32,
        after: Option<String>,
        order_by: Vec<RunsV2OrderBy>,
        filter: RunsFilterV2,
    ) -> async_graphql::Result<RunsV2Connection> {
        load_runs_page(ctx.data::<SqlitePool>()?, first, after, order_by, filter).await
    }

    async fn apps(
        &self,
        ctx: &Context<'_>,
        filter: Option<AppsFilterV1>,
    ) -> async_graphql::Result<Vec<App>> {
        let db = ctx.data::<SqlitePool>()?;
        let rows = match filter.and_then(|filter| filter.method) {
            Some(method) => {
                sqlx::query(
                    "SELECT id, name, sdk_language, sdk_version, framework, url, checksum, error, method, app_version, metadata FROM apps
                     WHERE archived_at IS NULL AND method = ? ORDER BY id ASC",
                )
                .bind(method.as_str())
                .fetch_all(db)
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT id, name, sdk_language, sdk_version, framework, url, checksum, error, method, app_version, metadata FROM apps
                     WHERE archived_at IS NULL ORDER BY id ASC",
                )
                .fetch_all(db)
                .await?
            }
        };
        rows.into_iter().map(app_from_row).collect()
    }

    async fn app(&self, ctx: &Context<'_>, id: Uuid) -> async_graphql::Result<Option<App>> {
        load_app(ctx.data::<SqlitePool>()?, &id.to_string()).await
    }

    async fn functions(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<Vec<Function>>> {
        load_functions(ctx.data::<SqlitePool>()?, None)
            .await
            .map(Some)
    }

    async fn function_by_slug(
        &self,
        ctx: &Context<'_>,
        query: FunctionQuery,
    ) -> async_graphql::Result<Option<Function>> {
        let _workspace_id = query.workspace_id;
        let db = ctx.data::<SqlitePool>()?;
        let row = sqlx::query(
            "SELECT id, name, slug, app_id, config
             FROM functions
             WHERE slug = ? AND archived_at IS NULL LIMIT 1",
        )
        .bind(query.function_slug)
        .fetch_optional(db)
        .await?;
        row.map(function_from_row).transpose()
    }

    async fn function_run(
        &self,
        ctx: &Context<'_>,
        query: FunctionRunQuery,
    ) -> async_graphql::Result<Option<FunctionRun>> {
        let _workspace_id = query.workspace_id;
        let run_id = query
            .function_run_id
            .to_string()
            .parse::<Ulid>()
            .map_err(|error| Error::new(format!("invalid run ID: {error}")))?;
        let run = load_legacy_function_run(ctx.data::<SqlitePool>()?, run_id)
            .await?
            .ok_or_else(|| Error::new("function run not found"))?;
        Ok(Some(run))
    }

    async fn run(
        &self,
        ctx: &Context<'_>,
        #[graphql(name = "runID")] run_id: String,
    ) -> async_graphql::Result<Option<FunctionRunV2>> {
        load_run(ctx.data::<SqlitePool>()?, &run_id).await
    }

    async fn run_trace(
        &self,
        ctx: &Context<'_>,
        #[graphql(name = "runID")] run_id: String,
    ) -> async_graphql::Result<RunTraceSpan> {
        let run = load_run(ctx.data::<SqlitePool>()?, &run_id)
            .await?
            .ok_or_else(|| Error::new("function run not found"))?;
        run.trace.ok_or_else(|| Error::new("run trace not found"))
    }

    #[graphql(name = "runTraceSpanOutputByID")]
    async fn run_trace_span_output_by_id(
        &self,
        ctx: &Context<'_>,
        #[graphql(name = "outputID")] output_id: String,
    ) -> async_graphql::Result<RunTraceSpanOutput> {
        let identifier = decode_span_output_id(&output_id)?;
        let parsed_run_id = Ulid::from_string(&identifier.run_id)
            .map_err(|error| Error::new(format!("invalid span identifier run ID: {error}")))?;
        let db = ctx.data::<SqlitePool>()?;
        let row = sqlx::query(
            "SELECT CAST(output AS TEXT) AS output, CAST(input AS TEXT) AS input FROM spans
             WHERE run_id = ? AND span_id = ? AND trace_id = ? LIMIT 1",
        )
        .bind(parsed_run_id.to_string())
        .bind(identifier.span_id)
        .bind(identifier.trace_id)
        .fetch_optional(db)
        .await?
        .ok_or_else(|| Error::new("span output not found"))?;
        let output: Option<String> = row.try_get("output")?;
        let input: Option<String> = row.try_get("input")?;
        let (data, error) = output
            .map(|output| decode_stored_span_output(&output))
            .transpose()?
            .unwrap_or((None, None));
        Ok(RunTraceSpanOutput {
            input: input.map(GraphqlBytes),
            data: data.map(GraphqlBytes),
            error,
        })
    }

    #[graphql(name = "runTrigger")]
    async fn run_trigger(
        &self,
        ctx: &Context<'_>,
        #[graphql(name = "runID")] run_id: String,
    ) -> async_graphql::Result<RunTraceTrigger> {
        let run_id = Ulid::from_string(&run_id)
            .map_err(|error| Error::new(format!("invalid run ID: {error}")))?
            .to_string();
        load_run_trigger(ctx.data::<SqlitePool>()?, &run_id).await
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Enum)]
enum AppMethod {
    #[graphql(name = "SERVE")]
    Serve,
    #[graphql(name = "CONNECT")]
    Connect,
    #[graphql(name = "API")]
    Api,
}

impl AppMethod {
    fn as_str(self) -> &'static str {
        match self {
            Self::Serve => "serve",
            Self::Connect => "connect",
            Self::Api => "api",
        }
    }
}

#[derive(InputObject)]
struct AppsFilterV1 {
    method: Option<AppMethod>,
}

#[derive(InputObject)]
struct FunctionQuery {
    #[graphql(default_with = "local_workspace_id()")]
    workspace_id: ID,
    function_slug: String,
}

#[derive(InputObject)]
struct EventQuery {
    #[graphql(default_with = "local_workspace_id()")]
    workspace_id: ID,
    event_id: ID,
}

#[derive(InputObject)]
struct FunctionRunQuery {
    #[graphql(default_with = "local_workspace_id()")]
    workspace_id: ID,
    function_run_id: ID,
}

#[derive(InputObject)]
struct EventsFilter {
    event_names: Option<Vec<String>>,
    #[graphql(name = "from")]
    from_time: GraphqlTime,
    #[graphql(default)]
    include_internal_events: bool,
    // The Go resolver accepts this field but does not apply it yet.
    query: Option<String>,
    until: Option<GraphqlTime>,
}

#[derive(InputObject)]
struct StreamQuery {
    after: Option<ID>,
    before: Option<ID>,
    #[graphql(default = 20)]
    limit: i32,
    include_internal_events: Option<bool>,
}

#[derive(InputObject)]
struct EventsQuery {
    #[graphql(default_with = "local_workspace_id()")]
    workspace_id: ID,
    last_event_id: Option<ID>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Enum)]
#[graphql(name = "ConnectV1ConnectionStatus")]
enum WorkerConnectionStatus {
    #[default]
    #[graphql(name = "CONNECTED")]
    Connected,
    #[graphql(name = "READY")]
    Ready,
    #[graphql(name = "DRAINING")]
    Draining,
    #[graphql(name = "DISCONNECTING")]
    Disconnecting,
    #[graphql(name = "DISCONNECTED")]
    Disconnected,
}

impl WorkerConnectionStatus {
    fn from_registry(status: i32) -> Self {
        match status {
            1 => Self::Ready,
            2 => Self::Draining,
            3 => Self::Disconnecting,
            4 => Self::Disconnected,
            _ => Self::Connected,
        }
    }

    fn as_registry(self) -> i32 {
        match self {
            Self::Connected => 0,
            Self::Ready => 1,
            Self::Draining => 2,
            Self::Disconnecting => 3,
            Self::Disconnected => 4,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Enum)]
#[graphql(name = "ConnectV1WorkerConnectionsOrderByField")]
enum WorkerConnectionsOrderByField {
    #[default]
    #[graphql(name = "CONNECTED_AT")]
    Connected,
    #[graphql(name = "LAST_HEARTBEAT_AT")]
    LastHeartbeat,
    #[graphql(name = "DISCONNECTED_AT")]
    Disconnected,
}

impl WorkerConnectionsOrderByField {
    fn cursor_key(self) -> &'static str {
        match self {
            Self::Connected => "connected_at",
            Self::LastHeartbeat => "last_heartbeat_at",
            Self::Disconnected => "disconnected_at",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
#[graphql(name = "ConnectV1WorkerConnectionsOrderByDirection")]
enum WorkerConnectionsOrderByDirection {
    #[graphql(name = "ASC")]
    Asc,
    #[graphql(name = "DESC")]
    Desc,
}

#[derive(InputObject)]
#[graphql(name = "ConnectV1WorkerConnectionsFilter")]
struct WorkerConnectionsFilter {
    from: Option<GraphqlTime>,
    until: Option<GraphqlTime>,
    #[graphql(default_with = "Some(WorkerConnectionsOrderByField::Connected)")]
    time_field: Option<WorkerConnectionsOrderByField>,
    status: Option<Vec<WorkerConnectionStatus>>,
    #[graphql(name = "appIDs")]
    app_ids: Option<Vec<GraphqlUuid>>,
}

#[derive(InputObject)]
#[graphql(name = "ConnectV1WorkerConnectionsOrderBy")]
struct WorkerConnectionsOrderBy {
    field: WorkerConnectionsOrderByField,
    direction: WorkerConnectionsOrderByDirection,
}

#[derive(Default, Deserialize, Serialize)]
struct WorkerConnectionPageCursor {
    id: String,
    #[serde(rename = "c", default)]
    cursors: BTreeMap<String, WorkerConnectionCursor>,
}

#[derive(Clone, Deserialize, Serialize)]
struct WorkerConnectionCursor {
    #[serde(rename = "f")]
    field: String,
    #[serde(rename = "v")]
    value: i64,
}

struct WorkerConnectionsConnection {
    edges: Vec<WorkerConnectionEdge>,
    page_info: EventsPageInfo,
    total_count: i32,
}

#[Object(name = "ConnectV1WorkerConnectionsConnection")]
impl WorkerConnectionsConnection {
    async fn edges(&self) -> &[WorkerConnectionEdge] {
        &self.edges
    }

    #[graphql(name = "pageInfo")]
    async fn page_info(&self) -> &EventsPageInfo {
        &self.page_info
    }

    #[graphql(name = "totalCount")]
    async fn total_count(&self) -> i32 {
        self.total_count
    }
}

struct WorkerConnectionEdge {
    node: WorkerConnection,
    cursor: String,
}

#[Object(name = "ConnectV1WorkerConnectionEdge")]
impl WorkerConnectionEdge {
    async fn node(&self) -> &WorkerConnection {
        &self.node
    }

    async fn cursor(&self) -> &str {
        &self.cursor
    }
}

struct WorkerConnection {
    snapshot: crate::connect_api::WorkerConnectionSnapshot,
}

impl WorkerConnection {
    fn new(snapshot: crate::connect_api::WorkerConnectionSnapshot) -> Self {
        Self { snapshot }
    }
}

async fn load_worker_connections(
    ctx: &Context<'_>,
    first: i32,
    after: Option<String>,
    order_by: Vec<WorkerConnectionsOrderBy>,
    filter: WorkerConnectionsFilter,
) -> async_graphql::Result<WorkerConnectionsConnection> {
    let api = ctx
        .data_opt::<GraphqlRuntimeContext>()
        .and_then(|runtime| runtime.connect_api.as_ref());
    let env_id = Uuid::parse_str(DEV_WORKSPACE_ID)
        .map_err(|error| Error::new(format!("invalid dev environment ID: {error}")))?;
    let account_id = Uuid::parse_str(DEV_ACCOUNT_ID)
        .map_err(|error| Error::new(format!("invalid dev account ID: {error}")))?;
    let app_ids = filter
        .app_ids
        .as_ref()
        .map(|ids| ids.iter().map(|id| id.0).collect::<Vec<_>>())
        .unwrap_or_default();
    let snapshots = match api {
        Some(api) => api
            .worker_connections(account_id, env_id, &app_ids)
            .await
            .map_err(Error::new)?,
        None => Vec::new(),
    };

    paginate_worker_connections(snapshots, first, after, order_by, filter)
}

fn paginate_worker_connections(
    mut snapshots: Vec<crate::connect_api::WorkerConnectionSnapshot>,
    first: i32,
    after: Option<String>,
    order_by: Vec<WorkerConnectionsOrderBy>,
    filter: WorkerConnectionsFilter,
) -> async_graphql::Result<WorkerConnectionsConnection> {
    let from = filter
        .from
        .as_ref()
        .map(|time| time.0.timestamp_millis())
        .unwrap_or(i64::MIN);
    let until = filter
        .until
        .as_ref()
        .map(|time| time.0.timestamp_millis())
        .unwrap_or_else(|| Utc::now().timestamp_millis());
    let statuses = filter.status.as_deref().unwrap_or_default();
    let app_ids = filter.app_ids.as_deref().unwrap_or_default();
    snapshots.retain(|snapshot| {
        worker_connection_time(
            snapshot,
            filter
                .time_field
                .unwrap_or(WorkerConnectionsOrderByField::Connected),
        )
        .is_some_and(|timestamp| timestamp >= from && timestamp < until)
            && (app_ids.is_empty()
                || snapshot
                    .app_id
                    .is_some_and(|app_id| app_ids.iter().any(|id| id.0 == app_id)))
            && (statuses.is_empty()
                || statuses
                    .iter()
                    .any(|status| status.as_registry() == snapshot.status))
    });

    let mut normalized_order = Vec::<(
        WorkerConnectionsOrderByField,
        WorkerConnectionsOrderByDirection,
    )>::new();
    for order in &order_by {
        if let Some((_, direction)) = normalized_order
            .iter_mut()
            .find(|(field, _)| *field == order.field)
        {
            *direction = order.direction;
        } else {
            normalized_order.push((order.field, order.direction));
        }
    }

    let request_cursor = after
        .as_deref()
        .and_then(|cursor| {
            base64::engine::general_purpose::STANDARD
                .decode(cursor)
                .ok()
        })
        .and_then(|bytes| serde_json::from_slice::<WorkerConnectionPageCursor>(&bytes).ok());
    if let Some(cursor) = request_cursor.as_ref()
        && !cursor.id.is_empty()
    {
        snapshots.retain(|snapshot| {
            normalized_order.iter().all(|(field, direction)| {
                let Some(cursor_value) = cursor.cursors.get(field.cursor_key()) else {
                    return true;
                };
                let Some(value) = worker_connection_time(snapshot, *field) else {
                    return false;
                };
                match direction {
                    WorkerConnectionsOrderByDirection::Asc => {
                        value > cursor_value.value
                            || (value == cursor_value.value && snapshot.id > cursor.id)
                    }
                    WorkerConnectionsOrderByDirection::Desc => {
                        value < cursor_value.value
                            || (value == cursor_value.value && snapshot.id > cursor.id)
                    }
                }
            })
        });
    }

    snapshots.sort_by(|left, right| {
        for (field, direction) in &normalized_order {
            let left_value = worker_connection_time(left, *field).unwrap_or_default();
            let right_value = worker_connection_time(right, *field).unwrap_or_default();
            let ordering = left_value.cmp(&right_value);
            let ordering = match direction {
                WorkerConnectionsOrderByDirection::Asc => ordering,
                WorkerConnectionsOrderByDirection::Desc => ordering.reverse(),
            };
            if ordering != std::cmp::Ordering::Equal {
                return ordering;
            }
        }
        left.id
            .cmp(&right.id)
            .then_with(|| left.app_id.cmp(&right.app_id))
    });

    let total_count = i32::try_from(snapshots.len())
        .map_err(|_| Error::new("worker connection count exceeds GraphQL Int range"))?;
    let page_size = if first > 0 && first < 400 {
        first as usize
    } else {
        40
    };
    let page = snapshots.into_iter().take(page_size).collect::<Vec<_>>();
    let edges = page
        .iter()
        .map(|snapshot| {
            let cursor = encode_worker_connection_cursor(snapshot, &normalized_order)?;
            Ok(WorkerConnectionEdge {
                node: WorkerConnection::new(snapshot.clone()),
                cursor,
            })
        })
        .collect::<async_graphql::Result<Vec<_>>>()?;
    let start_cursor = edges.first().map(|edge| edge.cursor.clone());
    let end_cursor = edges.last().map(|edge| edge.cursor.clone());
    let has_next_page = edges.len() == page_size;
    Ok(WorkerConnectionsConnection {
        edges,
        page_info: EventsPageInfo {
            has_next_page,
            has_previous_page: false,
            start_cursor,
            end_cursor,
        },
        total_count,
    })
}

fn worker_connection_time(
    snapshot: &crate::connect_api::WorkerConnectionSnapshot,
    field: WorkerConnectionsOrderByField,
) -> Option<i64> {
    match field {
        WorkerConnectionsOrderByField::Connected => Some(snapshot.connected_at_ms),
        WorkerConnectionsOrderByField::LastHeartbeat => snapshot.last_heartbeat_at_ms,
        WorkerConnectionsOrderByField::Disconnected => snapshot.disconnected_at_ms,
    }
}

fn encode_worker_connection_cursor(
    snapshot: &crate::connect_api::WorkerConnectionSnapshot,
    order_by: &[(
        WorkerConnectionsOrderByField,
        WorkerConnectionsOrderByDirection,
    )],
) -> async_graphql::Result<String> {
    let mut cursors = BTreeMap::new();
    for (field, _) in order_by {
        cursors.insert(
            field.cursor_key().to_owned(),
            WorkerConnectionCursor {
                field: field.cursor_key().to_owned(),
                value: worker_connection_time(snapshot, *field).unwrap_or_default(),
            },
        );
    }
    let bytes = serde_json::to_vec(&WorkerConnectionPageCursor {
        id: snapshot.id.clone(),
        cursors,
    })
    .map_err(|error| {
        Error::new(format!(
            "could not encode worker connection cursor: {error}"
        ))
    })?;
    Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
}

#[Object(name = "ConnectV1WorkerConnection")]
impl WorkerConnection {
    async fn id(&self) -> GraphqlUlid {
        GraphqlUlid(self.snapshot.id.clone())
    }

    #[graphql(name = "gatewayId")]
    async fn gateway_id(&self) -> GraphqlUlid {
        GraphqlUlid(self.snapshot.gateway_id.clone())
    }

    #[graphql(name = "instanceId")]
    async fn instance_id(&self) -> &str {
        &self.snapshot.instance_id
    }

    #[graphql(name = "workerIp")]
    async fn worker_ip(&self) -> &str {
        &self.snapshot.worker_ip
    }

    #[graphql(name = "maxWorkerConcurrency")]
    async fn max_worker_concurrency(&self) -> GraphqlInt64 {
        GraphqlInt64(self.snapshot.max_worker_concurrency)
    }

    #[graphql(name = "appName")]
    async fn app_name(&self) -> Option<&str> {
        Some(&self.snapshot.app_name)
    }

    #[graphql(name = "appID")]
    async fn app_id(&self) -> Option<GraphqlUuid> {
        self.snapshot.app_id.map(GraphqlUuid)
    }

    async fn app(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<App>> {
        let Some(app_id) = self.snapshot.app_id else {
            return Ok(None);
        };
        load_app(ctx.data::<SqlitePool>()?, &app_id.to_string()).await
    }

    #[graphql(name = "connectedAt")]
    async fn connected_at(&self) -> async_graphql::Result<GraphqlTime> {
        Ok(GraphqlTime(time_from_ms(self.snapshot.connected_at_ms)?))
    }

    #[graphql(name = "lastHeartbeatAt")]
    async fn last_heartbeat_at(&self) -> async_graphql::Result<Option<GraphqlTime>> {
        self.snapshot
            .last_heartbeat_at_ms
            .filter(|timestamp| *timestamp > 0)
            .map(|timestamp| time_from_ms(timestamp).map(GraphqlTime))
            .transpose()
    }

    async fn disconnected_at(&self) -> Option<GraphqlTime> {
        self.snapshot
            .disconnected_at_ms
            .filter(|timestamp| *timestamp > 0)
            .and_then(|timestamp| time_from_ms(timestamp).ok())
            .map(GraphqlTime)
    }

    #[graphql(name = "disconnectReason")]
    async fn disconnect_reason(&self) -> Option<&str> {
        self.snapshot.disconnect_reason.as_deref()
    }

    async fn status(&self) -> WorkerConnectionStatus {
        WorkerConnectionStatus::from_registry(self.snapshot.status)
    }

    #[graphql(name = "groupHash")]
    async fn group_hash(&self) -> &str {
        &self.snapshot.group_hash
    }

    #[graphql(name = "sdkLang")]
    async fn sdk_lang(&self) -> &str {
        &self.snapshot.sdk_lang
    }

    #[graphql(name = "sdkVersion")]
    async fn sdk_version(&self) -> &str {
        &self.snapshot.sdk_version
    }

    #[graphql(name = "sdkPlatform")]
    async fn sdk_platform(&self) -> &str {
        &self.snapshot.sdk_platform
    }

    #[graphql(name = "syncId")]
    async fn sync_id(&self) -> Option<GraphqlUuid> {
        self.snapshot.sync_id.map(GraphqlUuid)
    }

    #[graphql(name = "buildId")]
    async fn build_id(&self) -> Option<&str> {
        self.snapshot.app_version.as_deref()
    }

    #[graphql(name = "appVersion")]
    async fn app_version(&self) -> Option<&str> {
        self.snapshot.app_version.as_deref()
    }

    #[graphql(name = "functionCount")]
    async fn function_count(&self) -> i32 {
        self.snapshot.function_count
    }

    #[graphql(name = "cpuCores")]
    async fn cpu_cores(&self) -> i32 {
        self.snapshot.cpu_cores
    }

    #[graphql(name = "memBytes")]
    async fn mem_bytes(&self) -> i64 {
        self.snapshot.mem_bytes
    }

    async fn os(&self) -> &str {
        &self.snapshot.os
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum StreamType {
    #[graphql(name = "EVENT")]
    Event,
    #[graphql(name = "CRON")]
    Cron,
}

struct StreamItem {
    id: ID,
    trigger: String,
    kind: StreamType,
    created_at: GraphqlTime,
    runs: Vec<Option<FunctionRun>>,
    in_batch: bool,
}

#[Object(name = "StreamItem")]
impl StreamItem {
    async fn id(&self) -> &ID {
        &self.id
    }

    async fn trigger(&self) -> &str {
        &self.trigger
    }

    #[graphql(name = "type")]
    async fn stream_type(&self) -> StreamType {
        self.kind
    }

    #[graphql(name = "createdAt")]
    async fn created_at(&self) -> &GraphqlTime {
        &self.created_at
    }

    async fn runs(&self) -> Option<&[Option<FunctionRun>]> {
        Some(&self.runs)
    }

    #[graphql(name = "inBatch")]
    async fn in_batch(&self) -> bool {
        self.in_batch
    }
}

fn local_workspace_id() -> ID {
    ID::from("local")
}

#[derive(Clone)]
struct GraphqlRuntimeContext {
    valkey_config: crate::config::ValkeyConfig,
    queue_keys: QueueKeys,
    allow_connect: bool,
    direct_mode: bool,
    server_kind: crate::ServerKind,
    signing_key: Arc<String>,
    connect_api: Option<crate::connect_api::ConnectApi>,
    connection: Arc<tokio::sync::OnceCell<Option<MultiplexedConnection>>>,
}

impl GraphqlRuntimeContext {
    fn new(
        valkey_config: crate::config::ValkeyConfig,
        queue_keys: QueueKeys,
        allow_connect: bool,
        direct_mode: bool,
        server_kind: crate::ServerKind,
        signing_key: Arc<String>,
        connect_api: Option<crate::connect_api::ConnectApi>,
    ) -> Self {
        Self {
            valkey_config,
            queue_keys,
            allow_connect,
            direct_mode,
            server_kind,
            signing_key,
            connect_api,
            connection: Arc::new(tokio::sync::OnceCell::new()),
        }
    }

    async fn pending_steps(&self, run_id: &str) -> async_graphql::Result<i32> {
        let connection = self
            .connection
            .get_or_init(|| async {
                crate::valkey::data_connection(&self.valkey_config)
                    .await
                    .ok()
            })
            .await;
        let Some(mut connection) = connection.clone() else {
            // Go's legacy resolver ignores queue read errors and returns the
            // zero value for pending steps.
            return Ok(0);
        };
        let count = redis::cmd("ZCARD")
            .arg(self.queue_keys.run_index(run_id))
            .query_async::<i64>(&mut connection)
            .await
            .unwrap_or_default()
            .max(0);
        i32::try_from(count).map_err(|_| Error::new("pending step count exceeds GraphQL Int range"))
    }
}

struct App {
    id: String,
    name: String,
    sdk_language: String,
    sdk_version: String,
    framework: Option<String>,
    url: String,
    checksum: String,
    error: Option<String>,
    method: String,
    app_version: Option<String>,
    metadata: String,
}

#[Object]
impl App {
    async fn id(&self) -> ID {
        ID::from(self.id.clone())
    }

    #[graphql(name = "externalID")]
    async fn external_id(&self) -> &str {
        &self.name
    }

    async fn name(&self) -> &str {
        &self.name
    }

    #[graphql(name = "sdkLanguage")]
    async fn sdk_language(&self) -> &str {
        &self.sdk_language
    }

    #[graphql(name = "sdkVersion")]
    async fn sdk_version(&self) -> &str {
        &self.sdk_version
    }

    async fn framework(&self) -> Option<&str> {
        self.framework.as_deref()
    }

    async fn url(&self) -> Option<&str> {
        Some(&self.url)
    }

    async fn checksum(&self) -> Option<&str> {
        Some(&self.checksum)
    }

    async fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    async fn connected(&self) -> bool {
        self.error.is_none()
    }

    async fn method(&self) -> async_graphql::Result<AppMethod> {
        match self.method.as_str() {
            "serve" => Ok(AppMethod::Serve),
            "connect" => Ok(AppMethod::Connect),
            "api" => Ok(AppMethod::Api),
            _ => Err(Error::new("unknown connection type")),
        }
    }

    #[graphql(name = "appVersion")]
    async fn app_version(&self) -> Option<&str> {
        self.app_version.as_deref()
    }

    #[graphql(name = "sdkFeatureReadiness")]
    async fn sdk_feature_readiness(&self) -> async_graphql::Result<SDKFeatureReadiness> {
        sdk_feature_readiness(&self.metadata)
    }

    async fn function_count(&self, ctx: &Context<'_>) -> async_graphql::Result<i32> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM functions WHERE app_id = ? AND archived_at IS NULL",
        )
        .bind(&self.id)
        .fetch_one(ctx.data::<SqlitePool>()?)
        .await?;
        i32::try_from(count).map_err(|_| Error::new("app function count exceeds GraphQL Int range"))
    }

    async fn autodiscovered(&self) -> bool {
        crate::discovery::is_autodiscovered_url(&self.url)
    }

    async fn functions(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<Function>> {
        load_functions(ctx.data::<SqlitePool>()?, Some(&self.id)).await
    }
}

struct SDKFeatureReadiness {
    ai_metadata_extraction: Option<SDKFeatureStatus>,
    extended_traces: Option<SDKFeatureStatus>,
}

#[Object(name = "SDKFeatureReadiness")]
impl SDKFeatureReadiness {
    #[graphql(name = "aiMetadataExtraction")]
    async fn ai_metadata_extraction(&self) -> Option<&SDKFeatureStatus> {
        self.ai_metadata_extraction.as_ref()
    }

    #[graphql(name = "extendedTraces")]
    async fn extended_traces(&self) -> Option<&SDKFeatureStatus> {
        self.extended_traces.as_ref()
    }
}

struct SDKFeatureStatus {
    ready: bool,
    reason: Option<i32>,
}

#[Object(name = "SDKFeatureStatus")]
impl SDKFeatureStatus {
    async fn ready(&self) -> bool {
        self.ready
    }

    async fn reason(&self) -> Option<i32> {
        self.reason
    }
}

fn sdk_feature_readiness(metadata: &str) -> async_graphql::Result<SDKFeatureReadiness> {
    let metadata: serde_json::Value = serde_json::from_str(metadata)
        .map_err(|error| Error::new(format!("invalid app metadata: {error}")))?;
    let observations = metadata
        .get("featureObservations")
        .and_then(serde_json::Value::as_str)
        .map(serde_json::from_str::<serde_json::Value>)
        .transpose()
        .map_err(|error| Error::new(format!("invalid SDK feature observations: {error}")))?;
    let Some(observations) = observations else {
        return Ok(SDKFeatureReadiness {
            ai_metadata_extraction: None,
            extended_traces: None,
        });
    };
    let feature = |camel: &str, snake: &str, ready_reason: i32| {
        observations
            .get(camel)
            .or_else(|| observations.get(snake))
            .filter(|value| !value.is_null())
            .map(|value| {
                let reason = value
                    .get("readinessReason")
                    .or_else(|| value.get("readiness_reason"))
                    .and_then(serde_json::Value::as_i64)
                    .and_then(|reason| i32::try_from(reason).ok())
                    .unwrap_or_default();
                SDKFeatureStatus {
                    ready: reason == ready_reason,
                    reason: Some(reason),
                }
            })
    };
    Ok(SDKFeatureReadiness {
        ai_metadata_extraction: feature("aiMetadataExtraction", "ai_metadata_extraction", 1),
        extended_traces: feature("extendedTraces", "extended_traces", 1),
    })
}

struct Function {
    id: String,
    name: String,
    slug: String,
    app_id: String,
    config: String,
    config_value: serde_json::Value,
}

struct Event {
    id: GraphqlUlid,
    external_id: Option<String>,
    name: String,
    created_at: GraphqlTime,
    payload: String,
    raw: Option<String>,
}

struct StepEventWait {
    event_name: Option<String>,
    expression: Option<String>,
    expiry_time: GraphqlTime,
}

#[Object(name = "StepEventWait")]
impl StepEventWait {
    async fn event_name(&self) -> Option<&str> {
        self.event_name.as_deref()
    }

    async fn expression(&self) -> Option<&str> {
        self.expression.as_deref()
    }

    async fn expiry_time(&self) -> GraphqlTime {
        self.expiry_time.clone()
    }
}

#[Object(name = "Event")]
impl Event {
    async fn id(&self) -> GraphqlUlid {
        self.id.clone()
    }

    #[graphql(name = "externalID")]
    async fn external_id(&self) -> Option<&str> {
        self.external_id.as_deref()
    }

    async fn name(&self) -> Option<&str> {
        Some(&self.name)
    }

    async fn created_at(&self) -> Option<GraphqlTime> {
        Some(self.created_at.clone())
    }

    async fn payload(&self) -> Option<&str> {
        Some(&self.payload)
    }

    async fn status(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<EventStatus>> {
        let statuses =
            load_legacy_event_run_statuses(ctx.data::<SqlitePool>()?, &self.id.0).await?;
        let status = if statuses.is_empty() {
            EventStatus::NoFunctions
        } else {
            let failed = statuses
                .iter()
                .filter(|status| **status == FunctionRunStatus::Failed)
                .count();
            let running = statuses
                .iter()
                .filter(|status| **status == FunctionRunStatus::Running)
                .count();
            if failed > 0 {
                if failed == statuses.len() {
                    EventStatus::Failed
                } else {
                    EventStatus::PartiallyFailed
                }
            } else if running > 0 {
                EventStatus::Running
            } else {
                EventStatus::Completed
            }
        };
        Ok(Some(status))
    }

    async fn pending_runs(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<i32>> {
        let statuses =
            load_legacy_event_run_statuses(ctx.data::<SqlitePool>()?, &self.id.0).await?;
        let pending = statuses
            .iter()
            .filter(|status| **status == FunctionRunStatus::Running)
            .count();
        i32::try_from(pending)
            .map(Some)
            .map_err(|_| Error::new("pending run count exceeds GraphQL Int range"))
    }

    async fn raw(&self) -> Option<&str> {
        self.raw.as_deref()
    }

    async fn function_runs(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Option<Vec<FunctionRun>>> {
        load_legacy_function_runs(ctx.data::<SqlitePool>()?, &self.id.0)
            .await
            .map(Some)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum FunctionRunStatus {
    #[graphql(name = "COMPLETED")]
    Completed,
    #[graphql(name = "FAILED")]
    Failed,
    #[graphql(name = "CANCELLED")]
    Cancelled,
    #[graphql(name = "RUNNING")]
    Running,
    #[graphql(name = "QUEUED")]
    Queued,
    #[graphql(name = "SKIPPED")]
    Skipped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum EventStatus {
    #[graphql(name = "RUNNING")]
    Running,
    #[graphql(name = "COMPLETED")]
    Completed,
    #[graphql(name = "PAUSED")]
    Paused,
    #[graphql(name = "FAILED")]
    Failed,
    #[graphql(name = "PARTIALLY_FAILED")]
    PartiallyFailed,
    #[graphql(name = "NO_FUNCTIONS")]
    NoFunctions,
}

struct FunctionRun {
    id: String,
    function_id: String,
    event_id: GraphqlUlid,
    started_at: GraphqlTime,
    finished_at: Option<GraphqlTime>,
    batch_id: Option<GraphqlUlid>,
    status: Option<FunctionRunStatus>,
    output: Option<String>,
    cron: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum HistoryType {
    #[graphql(name = "FunctionCancelled")]
    FunctionCancelled,
    #[graphql(name = "FunctionCompleted")]
    FunctionCompleted,
    #[graphql(name = "FunctionFailed")]
    FunctionFailed,
    #[graphql(name = "FunctionScheduled")]
    FunctionScheduled,
    #[graphql(name = "FunctionStarted")]
    FunctionStarted,
    #[graphql(name = "FunctionStatusUpdated")]
    FunctionStatusUpdated,
    #[graphql(name = "None")]
    None,
    #[graphql(name = "StepCompleted")]
    StepCompleted,
    #[graphql(name = "StepErrored")]
    StepErrored,
    #[graphql(name = "StepFailed")]
    StepFailed,
    #[graphql(name = "StepScheduled")]
    StepScheduled,
    #[graphql(name = "StepSleeping")]
    StepSleeping,
    #[graphql(name = "StepStarted")]
    StepStarted,
    #[graphql(name = "StepWaiting")]
    StepWaiting,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum HistoryStepType {
    #[graphql(name = "Run")]
    Run,
    #[graphql(name = "Send")]
    Send,
    #[graphql(name = "Sleep")]
    Sleep,
    #[graphql(name = "Wait")]
    Wait,
}

struct RunHistoryItem {
    id: GraphqlUlid,
    attempt: i32,
    created_at: GraphqlTime,
    function_version: i32,
    group_id: Option<Uuid>,
    kind: HistoryTypeValue,
    cancel: Option<RunHistoryCancel>,
    result: Option<RunHistoryResult>,
    sleep: Option<RunHistorySleep>,
    step_name: Option<String>,
    step_type: Option<HistoryStepType>,
    url: Option<String>,
    wait_for_event: Option<RunHistoryWaitForEvent>,
    wait_result: Option<RunHistoryWaitResult>,
    invoke_function: Option<RunHistoryInvokeFunction>,
    invoke_function_result: Option<RunHistoryInvokeFunctionResult>,
}

/// gqlgen serializes these two stored values even though its SDL omits them.
/// Keep the declared enum schema unchanged while preserving that wire output.
struct HistoryTypeValue(String);

impl OutputType for HistoryTypeValue {
    fn type_name() -> Cow<'static, str> {
        Cow::Borrowed("HistoryType")
    }

    fn create_type_info(registry: &mut async_graphql::registry::Registry) -> String {
        <HistoryType as OutputType>::create_type_info(registry)
    }

    fn resolve(
        &self,
        _ctx: &ContextSelectionSet<'_>,
        _field: &Positioned<async_graphql::parser::types::Field>,
    ) -> impl Future<Output = ServerResult<Value>> + Send {
        std::future::ready(Ok(Value::Enum(async_graphql::Name::new(self.0.clone()))))
    }
}

struct RunHistoryCancel {
    event_id: Option<GraphqlUlid>,
    expression: Option<String>,
    user_id: Option<Uuid>,
}

struct RunHistoryResult {
    duration_ms: i32,
    error_code: Option<String>,
    framework: Option<String>,
    platform: Option<String>,
    sdk_language: String,
    sdk_version: String,
    size_bytes: i32,
}

struct RunHistorySleep {
    until: GraphqlTime,
}

struct RunHistoryWaitForEvent {
    event_name: String,
    expression: Option<String>,
    timeout: GraphqlTime,
}

struct RunHistoryWaitResult {
    event_id: Option<GraphqlUlid>,
    timeout: bool,
}

struct RunHistoryInvokeFunction {
    event_id: GraphqlUlid,
    function_id: String,
    correlation_id: String,
    timeout: GraphqlTime,
}

struct RunHistoryInvokeFunctionResult {
    event_id: Option<GraphqlUlid>,
    run_id: Option<GraphqlUlid>,
    timeout: bool,
}

#[derive(Deserialize, Default)]
struct StoredHistoryCancel {
    #[serde(default, rename = "eventID", alias = "EventID", alias = "event_id")]
    event_id: Option<String>,
    #[serde(default)]
    expression: Option<String>,
    #[serde(default, rename = "userID", alias = "UserID", alias = "user_id")]
    user_id: Option<String>,
}

#[derive(Deserialize, Default)]
struct StoredHistoryResult {
    #[serde(default, rename = "response_duration_ms", alias = "durationMS")]
    duration_ms: i32,
    #[serde(default, rename = "error_code", alias = "errorCode")]
    error_code: Option<String>,
    #[serde(default)]
    framework: Option<String>,
    #[serde(default)]
    platform: Option<String>,
    #[serde(default, rename = "sdk_language", alias = "sdkLanguage")]
    sdk_language: String,
    #[serde(default, rename = "sdk_version", alias = "sdkVersion")]
    sdk_version: String,
    #[serde(default, rename = "response_size_bytes", alias = "sizeBytes")]
    size_bytes: i32,
}

#[derive(Deserialize, Default)]
struct StoredHistoryOutput {
    #[serde(default)]
    output: Option<String>,
    #[serde(default, rename = "response_duration_ms")]
    _duration_ms: Option<i64>,
    #[serde(default, rename = "error_code")]
    _error_code: Option<String>,
    #[serde(default)]
    _framework: Option<String>,
    #[serde(default, rename = "response_headers")]
    _response_headers: Option<HashMap<String, Vec<String>>>,
    #[serde(default, rename = "raw_output")]
    _raw_output: serde_json::Value,
    #[serde(default)]
    _platform: Option<String>,
    #[serde(default, rename = "sdk_language")]
    _sdk_language: Option<String>,
    #[serde(default, rename = "sdk_version")]
    _sdk_version: Option<String>,
    #[serde(default, rename = "response_size_bytes")]
    _size_bytes: Option<i64>,
    #[serde(default)]
    _stack: Option<Vec<HashMap<String, serde_json::Value>>>,
}

#[derive(Deserialize, Default)]
struct StoredHistorySleep {
    #[serde(default)]
    until: String,
}

#[derive(Deserialize, Default)]
struct StoredHistoryWaitForEvent {
    #[serde(default, rename = "event_name", alias = "eventName")]
    event_name: String,
    #[serde(default)]
    expression: Option<String>,
    #[serde(default)]
    timeout: String,
}

#[derive(Deserialize, Default)]
struct StoredHistoryWaitResult {
    #[serde(default, rename = "event_id", alias = "eventID")]
    event_id: Option<String>,
    #[serde(default)]
    timeout: bool,
}

#[derive(Deserialize, Default)]
struct StoredHistoryInvokeFunction {
    #[serde(default, rename = "event_id", alias = "eventID")]
    event_id: String,
    #[serde(default, rename = "function_id", alias = "functionID")]
    function_id: String,
    #[serde(default, rename = "correlation_id", alias = "correlationID")]
    correlation_id: String,
    #[serde(default)]
    timeout: String,
}

#[derive(Deserialize, Default)]
struct StoredHistoryInvokeFunctionResult {
    #[serde(default, rename = "event_id", alias = "eventID")]
    event_id: Option<String>,
    #[serde(default, rename = "run_id", alias = "runID")]
    run_id: Option<String>,
    #[serde(default)]
    timeout: bool,
}

#[derive(serde::Deserialize)]
struct SpanOutputIdentifier {
    #[serde(rename = "sid")]
    span_id: String,
    #[serde(rename = "rid")]
    run_id: String,
    #[serde(rename = "tid")]
    trace_id: String,
    #[serde(rename = "preview")]
    preview: Option<bool>,
}

struct RunTraceSpanOutput {
    input: Option<GraphqlBytes>,
    data: Option<GraphqlBytes>,
    error: Option<StepError>,
}

struct RunTraceTrigger {
    event_name: Option<String>,
    ids: Vec<GraphqlUlid>,
    payloads: Vec<GraphqlBytes>,
    timestamp: GraphqlTime,
    is_batch: bool,
    batch_id: Option<GraphqlUlid>,
    cron: Option<String>,
}

#[Object(name = "RunTraceTrigger")]
impl RunTraceTrigger {
    async fn event_name(&self) -> Option<&str> {
        self.event_name.as_deref()
    }

    #[graphql(name = "IDs")]
    async fn ids(&self) -> &[GraphqlUlid] {
        &self.ids
    }

    async fn payloads(&self) -> &[GraphqlBytes] {
        &self.payloads
    }

    async fn timestamp(&self) -> GraphqlTime {
        self.timestamp.clone()
    }

    async fn is_batch(&self) -> bool {
        self.is_batch
    }

    #[graphql(name = "batchID")]
    async fn batch_id(&self) -> Option<GraphqlUlid> {
        self.batch_id.clone()
    }

    async fn cron(&self) -> Option<&str> {
        self.cron.as_deref()
    }
}

#[Object(name = "RunTraceSpanOutput")]
impl RunTraceSpanOutput {
    async fn input(&self) -> Option<&GraphqlBytes> {
        self.input.as_ref()
    }

    async fn data(&self) -> Option<&GraphqlBytes> {
        self.data.as_ref()
    }

    async fn error(&self) -> Option<&StepError> {
        self.error.as_ref()
    }
}

struct StepError {
    message: String,
    name: Option<String>,
    stack: Option<String>,
    cause: Option<GraphqlUnknown>,
}

#[Object(name = "StepError")]
impl StepError {
    async fn message(&self) -> &str {
        &self.message
    }

    async fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    async fn stack(&self) -> Option<&str> {
        self.stack.as_deref()
    }

    async fn cause(&self) -> Option<&GraphqlUnknown> {
        self.cause.as_ref()
    }
}

#[derive(Clone)]
struct GraphqlUnknown(serde_json::Value);

#[Scalar(name = "Unknown")]
impl ScalarType for GraphqlUnknown {
    fn parse(value: Value) -> InputValueResult<Self> {
        let value: serde_json::Value = value
            .try_into()
            .map_err(|error: serde_json::Error| InputValueError::custom(error.to_string()))?;
        Ok(Self(value))
    }

    fn to_value(&self) -> Value {
        Value::try_from(self.0.clone()).unwrap_or(Value::Null)
    }
}

#[derive(Clone)]
struct GraphqlBytes(String);

#[derive(Clone, Debug)]
struct GraphqlMap(serde_json::Map<String, serde_json::Value>);

#[Scalar(name = "Map")]
impl ScalarType for GraphqlMap {
    fn parse(value: async_graphql::Value) -> InputValueResult<Self> {
        if !matches!(&value, async_graphql::Value::Object(_)) {
            return Err(InputValueError::expected_type(value));
        }
        let value: serde_json::Value = value
            .try_into()
            .map_err(|error: serde_json::Error| InputValueError::custom(error.to_string()))?;
        let serde_json::Value::Object(value) = value else {
            return Err(InputValueError::custom("expected object"));
        };
        Ok(Self(value))
    }

    fn to_value(&self) -> async_graphql::Value {
        async_graphql::Value::try_from(serde_json::Value::Object(self.0.clone()))
            .unwrap_or(async_graphql::Value::Null)
    }
}

#[Scalar(name = "Bytes")]
impl ScalarType for GraphqlBytes {
    fn parse(value: async_graphql::Value) -> InputValueResult<Self> {
        let async_graphql::Value::String(value) = value else {
            return Err(InputValueError::expected_type(value));
        };
        Ok(Self(value))
    }

    fn to_value(&self) -> async_graphql::Value {
        async_graphql::Value::String(self.0.clone())
    }
}

fn decode_span_output_id(output_id: &str) -> async_graphql::Result<SpanOutputIdentifier> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(output_id)
        .map_err(|error| Error::new(format!("error parsing span identifier: {error}")))?;
    let identifier: SpanOutputIdentifier = serde_json::from_slice(&bytes)
        .map_err(|error| Error::new(format!("error parsing span identifier: {error}")))?;
    if identifier.span_id.is_empty()
        || identifier.run_id.is_empty()
        || identifier.trace_id.is_empty()
        || identifier.preview != Some(true)
    {
        return Err(Error::new(
            "error parsing span identifier: missing scoped preview fields",
        ));
    }
    Ok(identifier)
}

fn decode_stored_span_output(
    raw: &str,
) -> async_graphql::Result<(Option<String>, Option<StepError>)> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return Ok((Some(raw.to_owned()), None));
    };
    let Some(object) = value.as_object() else {
        return Ok((Some(raw.to_owned()), None));
    };
    if object.contains_key("name") && object.contains_key("data") {
        return Ok((Some(raw.to_owned()), None));
    }
    if let Some(error) = object.get("error") {
        let message = error
            .get("message")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let name = error
            .get("name")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        let stack = error
            .get("stack")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .or_else(|| message.is_empty().then(|| error.to_string()));
        return Ok((
            None,
            Some(StepError {
                message,
                name,
                stack,
                cause: error.get("cause").cloned().map(GraphqlUnknown),
            }),
        ));
    }
    if let Some(data) = object.get("data") {
        return serde_json::to_string(data)
            .map(|data| (Some(data), None))
            .map_err(|error| Error::new(format!("could not decode span output: {error}")));
    }
    Ok((Some(raw.to_owned()), None))
}

struct FunctionRunV2 {
    id: GraphqlUlid,
    app_id: Uuid,
    trace_id: String,
    function_id: String,
    queued_at: GraphqlTime,
    started_at: Option<GraphqlTime>,
    ended_at: Option<GraphqlTime>,
    status: FunctionRunStatus,
    is_batch: bool,
    batch_created_at: Option<GraphqlTime>,
    cron_schedule: Option<String>,
    trace: Option<RunTraceSpan>,
}

#[Object(name = "FunctionRunV2")]
impl FunctionRunV2 {
    async fn id(&self) -> GraphqlUlid {
        self.id.clone()
    }

    #[graphql(name = "appID")]
    async fn app_id(&self) -> Uuid {
        self.app_id
    }

    #[graphql(name = "functionID")]
    async fn function_id(&self) -> async_graphql::Result<Uuid> {
        Uuid::parse_str(&self.function_id)
            .map_err(|error| Error::new(format!("invalid run function ID: {error}")))
    }

    #[graphql(name = "traceID")]
    async fn trace_id(&self) -> &str {
        &self.trace_id
    }

    async fn function(&self, ctx: &Context<'_>) -> async_graphql::Result<Function> {
        load_function_by_id(ctx.data::<SqlitePool>()?, &self.function_id)
            .await?
            .ok_or_else(|| Error::new("function run function not found"))
    }

    async fn app(&self, ctx: &Context<'_>) -> async_graphql::Result<App> {
        load_app(ctx.data::<SqlitePool>()?, &self.app_id.to_string())
            .await?
            .ok_or_else(|| Error::new("function run app not found"))
    }

    async fn queued_at(&self) -> GraphqlTime {
        self.queued_at.clone()
    }

    async fn started_at(&self) -> Option<GraphqlTime> {
        self.started_at.clone()
    }

    async fn ended_at(&self) -> Option<GraphqlTime> {
        self.ended_at.clone()
    }

    async fn status(&self) -> FunctionRunStatus {
        self.status
    }

    async fn is_batch(&self) -> bool {
        self.is_batch
    }

    async fn batch_created_at(&self) -> Option<GraphqlTime> {
        self.batch_created_at.clone()
    }

    async fn cron_schedule(&self) -> Option<&str> {
        self.cron_schedule.as_deref()
    }

    async fn event_name(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<String>> {
        load_run_event_name(ctx.data::<SqlitePool>()?, &self.id.0).await
    }

    async fn is_deferred(&self, ctx: &Context<'_>) -> async_graphql::Result<bool> {
        let row = sqlx::query(
            "SELECT is_deferred FROM spans
             WHERE run_id = ? AND name = 'executor.run'
             ORDER BY start_time, span_id LIMIT 1",
        )
        .bind(&self.id.0)
        .fetch_optional(ctx.data::<SqlitePool>()?)
        .await?;
        row.map(|row| row.try_get::<Option<bool>, _>("is_deferred"))
            .transpose()
            .map(|value| value.flatten().unwrap_or(false))
            .map_err(Into::into)
    }

    async fn trace(&self) -> Option<&RunTraceSpan> {
        self.trace.as_ref()
    }

    async fn defers(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<RunDefer>> {
        load_run_defers(ctx.data::<SqlitePool>()?, &self.id.0).await
    }

    async fn sibling_defers(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<RunDefer>> {
        let db = ctx.data::<SqlitePool>()?;
        let parents = load_run_deferred_from(db, &self.id.0).await?;
        let mut siblings = Vec::new();
        for parent in parents {
            for defer in load_run_defers(db, &parent.run_id.0).await? {
                if defer
                    .run_id
                    .as_ref()
                    .is_none_or(|run_id| run_id.0 != self.id.0)
                {
                    siblings.push(defer);
                }
            }
        }
        Ok(siblings)
    }

    async fn deferred_from(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Vec<RunDeferredFrom>> {
        load_run_deferred_from(ctx.data::<SqlitePool>()?, &self.id.0).await
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum RunDeferStatus {
    #[graphql(name = "SCHEDULED")]
    Scheduled,
    #[graphql(name = "ABORTED")]
    Aborted,
    #[graphql(name = "REJECTED")]
    Rejected,
}

struct RunDefer {
    hashed_defer_id: String,
    userland_defer_id: String,
    fn_slug: String,
    status: RunDeferStatus,
    run_id: Option<GraphqlUlid>,
}

#[Object(name = "RunDefer")]
impl RunDefer {
    #[graphql(name = "hashedDeferID")]
    async fn hashed_defer_id(&self) -> &str {
        &self.hashed_defer_id
    }

    #[graphql(name = "userlandDeferID")]
    async fn userland_defer_id(&self) -> &str {
        &self.userland_defer_id
    }

    #[graphql(name = "fnSlug")]
    async fn fn_slug(&self) -> &str {
        &self.fn_slug
    }

    async fn status(&self) -> RunDeferStatus {
        self.status
    }

    async fn function(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<Function>> {
        load_function_by_slug_any(ctx.data::<SqlitePool>()?, &self.fn_slug).await
    }

    #[graphql(name = "runID")]
    async fn run_id(&self) -> Option<GraphqlUlid> {
        self.run_id.clone()
    }

    async fn run(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<FunctionRunV2>> {
        match &self.run_id {
            Some(run_id) => load_run(ctx.data::<SqlitePool>()?, &run_id.0).await,
            None => Ok(None),
        }
    }
}

struct RunDeferredFrom {
    run_id: GraphqlUlid,
    fn_slug: String,
}

#[Object(name = "RunDeferredFrom")]
impl RunDeferredFrom {
    #[graphql(name = "runID")]
    async fn run_id(&self) -> GraphqlUlid {
        self.run_id.clone()
    }

    async fn function(&self, ctx: &Context<'_>) -> async_graphql::Result<Function> {
        load_function_by_slug_any(ctx.data::<SqlitePool>()?, &self.fn_slug)
            .await?
            .ok_or_else(|| Error::new("deferred-from function not found"))
    }

    async fn run(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<FunctionRunV2>> {
        load_run(ctx.data::<SqlitePool>()?, &self.run_id.0).await
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
#[allow(clippy::enum_variant_names)]
enum RunsV2OrderByField {
    #[graphql(name = "QUEUED_AT")]
    QueuedAt,
    #[graphql(name = "STARTED_AT")]
    StartedAt,
    #[graphql(name = "ENDED_AT")]
    EndedAt,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum RunsOrderByDirection {
    #[graphql(name = "ASC")]
    Asc,
    #[graphql(name = "DESC")]
    Desc,
}

#[derive(Clone, InputObject)]
#[graphql(name = "RunsV2OrderBy")]
struct RunsV2OrderBy {
    field: RunsV2OrderByField,
    direction: RunsOrderByDirection,
}

#[derive(Clone, InputObject)]
#[graphql(name = "RunsFilterV2")]
struct RunsFilterV2 {
    from: GraphqlTime,
    until: Option<GraphqlTime>,
    #[graphql(default_with = "Some(default_runs_time_field())")]
    time_field: Option<RunsV2OrderByField>,
    status: Option<Vec<FunctionRunStatus>>,
    #[graphql(name = "functionIDs")]
    function_ids: Option<Vec<Uuid>>,
    #[graphql(name = "appIDs")]
    app_ids: Option<Vec<Uuid>>,
    #[graphql(name = "isDeferred")]
    is_deferred: Option<bool>,
    query: Option<String>,
}

struct RunsV2Connection {
    edges: Vec<FunctionRunV2Edge>,
    page_info: EventsPageInfo,
    total_count: i32,
}

#[Object(name = "RunsV2Connection")]
impl RunsV2Connection {
    async fn edges(&self) -> &[FunctionRunV2Edge] {
        &self.edges
    }

    #[graphql(name = "pageInfo")]
    async fn page_info(&self) -> &EventsPageInfo {
        &self.page_info
    }

    #[graphql(name = "totalCount")]
    async fn total_count(&self) -> i32 {
        self.total_count
    }
}

struct FunctionRunV2Edge {
    node: FunctionRunV2,
    cursor: String,
}

#[Object(name = "FunctionRunV2Edge")]
impl FunctionRunV2Edge {
    async fn node(&self) -> &FunctionRunV2 {
        &self.node
    }

    async fn cursor(&self) -> &str {
        &self.cursor
    }
}

struct EventV2 {
    workspace_id: Uuid,
    id: GraphqlUlid,
    idempotency_key: Option<String>,
    name: String,
    occurred_at: GraphqlTime,
    raw: String,
    received_at: GraphqlTime,
    source: Option<EventSource>,
    version: Option<String>,
}

#[Object(name = "EventV2")]
impl EventV2 {
    #[graphql(name = "envID")]
    async fn env_id(&self) -> Uuid {
        self.workspace_id
    }

    async fn id(&self) -> GraphqlUlid {
        self.id.clone()
    }

    #[graphql(name = "idempotencyKey")]
    async fn idempotency_key(&self) -> Option<&str> {
        self.idempotency_key.as_deref()
    }

    async fn name(&self) -> &str {
        &self.name
    }

    #[graphql(name = "occurredAt")]
    async fn occurred_at(&self) -> GraphqlTime {
        self.occurred_at.clone()
    }

    async fn raw(&self) -> &str {
        &self.raw
    }

    #[graphql(name = "receivedAt")]
    async fn received_at(&self) -> GraphqlTime {
        self.received_at.clone()
    }

    async fn runs(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<FunctionRunV2>> {
        let db = ctx.data::<SqlitePool>()?;
        let rows = sqlx::query(
            "SELECT run_id, status FROM trace_runs
             WHERE INSTR(CAST(trigger_ids AS TEXT), ?) > 0",
        )
        .bind(&self.id.0)
        .fetch_all(db)
        .await?;
        let mut runs = Vec::with_capacity(rows.len());
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            let status: i64 = row.try_get("status")?;
            if trace_run_status(status).is_err() {
                continue;
            }
            if let Some(run) = load_run(db, &run_id).await? {
                runs.push(run);
            }
        }
        Ok(runs)
    }

    async fn source(&self) -> Option<&EventSource> {
        self.source.as_ref()
    }

    async fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }
}

struct EventSource {
    id: String,
    name: Option<String>,
}

#[Object(name = "EventSource")]
impl EventSource {
    async fn id(&self) -> ID {
        ID::from(self.id.clone())
    }

    async fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    #[graphql(name = "sourceKind")]
    async fn source_kind(&self) -> &str {
        "TODO"
    }
}

struct EventsConnection {
    edges: Vec<EventsEdge>,
    page_info: EventsPageInfo,
    total_count: i32,
}

#[Object(name = "EventsConnection")]
impl EventsConnection {
    async fn edges(&self) -> &[EventsEdge] {
        &self.edges
    }

    #[graphql(name = "pageInfo")]
    async fn page_info(&self) -> &EventsPageInfo {
        &self.page_info
    }

    #[graphql(name = "totalCount")]
    async fn total_count(&self) -> i32 {
        self.total_count
    }
}

struct EventsEdge {
    node: EventV2,
    cursor: String,
}

#[Object(name = "EventsEdge")]
impl EventsEdge {
    async fn node(&self) -> &EventV2 {
        &self.node
    }

    async fn cursor(&self) -> &str {
        &self.cursor
    }
}

struct EventsPageInfo {
    has_next_page: bool,
    has_previous_page: bool,
    start_cursor: Option<String>,
    end_cursor: Option<String>,
}

#[Object(name = "PageInfo")]
impl EventsPageInfo {
    #[graphql(name = "hasNextPage")]
    async fn has_next_page(&self) -> bool {
        self.has_next_page
    }

    #[graphql(name = "hasPreviousPage")]
    async fn has_previous_page(&self) -> bool {
        self.has_previous_page
    }

    #[graphql(name = "startCursor")]
    async fn start_cursor(&self) -> Option<&str> {
        self.start_cursor.as_deref()
    }

    #[graphql(name = "endCursor")]
    async fn end_cursor(&self) -> Option<&str> {
        self.end_cursor.as_deref()
    }
}

#[derive(Clone)]
struct GraphqlTime(DateTime<Utc>);

#[Scalar(name = "Time")]
impl ScalarType for GraphqlTime {
    fn parse(value: async_graphql::Value) -> InputValueResult<Self> {
        let async_graphql::Value::String(value) = value else {
            return Err(InputValueError::expected_type(value));
        };
        DateTime::parse_from_rfc3339(&value)
            .map(|value| Self(value.with_timezone(&Utc)))
            .map_err(|error| InputValueError::custom(error.to_string()))
    }

    fn to_value(&self) -> async_graphql::Value {
        async_graphql::Value::String(self.0.to_rfc3339_opts(SecondsFormat::AutoSi, true))
    }
}

#[derive(Clone)]
struct GraphqlUlid(String);

#[Scalar(name = "ULID")]
impl ScalarType for GraphqlUlid {
    fn parse(value: async_graphql::Value) -> InputValueResult<Self> {
        let async_graphql::Value::String(value) = value else {
            return Err(InputValueError::expected_type(value));
        };
        Ulid::from_string(&value)
            .map(|_| Self(value))
            .map_err(|error| InputValueError::custom(error.to_string()))
    }

    fn to_value(&self) -> async_graphql::Value {
        async_graphql::Value::String(self.0.clone())
    }
}

#[derive(Clone, Copy)]
struct GraphqlUuid(Uuid);

#[Scalar(name = "UUID")]
impl ScalarType for GraphqlUuid {
    fn parse(value: async_graphql::Value) -> InputValueResult<Self> {
        let async_graphql::Value::String(value) = value else {
            return Err(InputValueError::expected_type(value));
        };
        Uuid::parse_str(&value)
            .map(Self)
            .map_err(|error| InputValueError::custom(error.to_string()))
    }

    fn to_value(&self) -> async_graphql::Value {
        async_graphql::Value::String(self.0.to_string())
    }
}

#[derive(Clone, Copy)]
struct GraphqlInt64(i64);

#[Scalar(name = "Int64")]
impl ScalarType for GraphqlInt64 {
    fn parse(value: async_graphql::Value) -> InputValueResult<Self> {
        match value {
            async_graphql::Value::Number(value) => value
                .as_i64()
                .map(Self)
                .ok_or_else(|| InputValueError::custom("expected a signed 64-bit integer")),
            async_graphql::Value::String(value) => value
                .parse::<i64>()
                .map(Self)
                .map_err(|error| InputValueError::custom(error.to_string())),
            value => Err(InputValueError::expected_type(value)),
        }
    }

    fn to_value(&self) -> async_graphql::Value {
        async_graphql::Value::Number(self.0.into())
    }
}

struct RunTraceSpan {
    run_id: GraphqlUlid,
    span_id: String,
    trace_id: String,
    name: String,
    status: RunTraceSpanStatus,
    attempts: Option<i32>,
    duration: Option<i32>,
    output_id: Option<String>,
    queued_at: GraphqlTime,
    scheduled_at: Option<GraphqlTime>,
    started_at: Option<GraphqlTime>,
    ended_at: Option<GraphqlTime>,
    step_op: Option<TraceStepOp>,
    step_type: String,
    step_info: Option<TraceStepInfo>,
    step_id: Option<String>,
    group_id: Option<String>,
    group_kind: Option<String>,
    origin: Option<String>,
    is_userland: bool,
    userland_span: Option<UserlandSpan>,
    metadata: Vec<RunTraceSpanMetadata>,
    response: Option<RunTraceSpanResponseInfo>,
    skip_reason: Option<String>,
    skip_existing_run_id: Option<String>,
    parent_span_id: Option<String>,
    debug_run_id: Option<GraphqlUlid>,
    debug_session_id: Option<GraphqlUlid>,
    is_root: bool,
    children_spans: Vec<RunTraceSpan>,
}

#[derive(Clone)]
struct UserlandSpan {
    span_name: Option<String>,
    span_kind: Option<String>,
    service_name: Option<String>,
    resource_attrs: Option<GraphqlBytes>,
    scope_name: Option<String>,
    scope_version: Option<String>,
    span_attrs: Option<GraphqlBytes>,
}

#[Object(name = "UserlandSpan")]
impl UserlandSpan {
    async fn span_name(&self) -> Option<&str> {
        self.span_name.as_deref()
    }
    async fn span_kind(&self) -> Option<&str> {
        self.span_kind.as_deref()
    }
    async fn service_name(&self) -> Option<&str> {
        self.service_name.as_deref()
    }
    async fn resource_attrs(&self) -> Option<&GraphqlBytes> {
        self.resource_attrs.as_ref()
    }
    async fn scope_name(&self) -> Option<&str> {
        self.scope_name.as_deref()
    }
    async fn scope_version(&self) -> Option<&str> {
        self.scope_version.as_deref()
    }
    async fn span_attrs(&self) -> Option<&GraphqlBytes> {
        self.span_attrs.as_ref()
    }
}

#[derive(Clone)]
struct RunTraceSpanMetadata {
    scope: GraphqlSpanMetadataScope,
    kind: GraphqlSpanMetadataKind,
    values: GraphqlSpanMetadataValues,
    updated_at: GraphqlTime,
}

#[Object(name = "SpanMetadata")]
impl RunTraceSpanMetadata {
    async fn scope(&self) -> &GraphqlSpanMetadataScope {
        &self.scope
    }
    async fn kind(&self) -> &GraphqlSpanMetadataKind {
        &self.kind
    }
    async fn values(&self) -> &GraphqlSpanMetadataValues {
        &self.values
    }
    async fn updated_at(&self) -> GraphqlTime {
        self.updated_at.clone()
    }
}

#[derive(Clone)]
struct RunTraceSpanResponseInfo {
    status_code: i32,
    headers: GraphqlHttpHeaders,
}

#[Object(name = "RunTraceSpanResponseInfo")]
impl RunTraceSpanResponseInfo {
    async fn status_code(&self) -> i32 {
        self.status_code
    }
    async fn headers(&self) -> &GraphqlHttpHeaders {
        &self.headers
    }
}

#[derive(Clone)]
struct GraphqlHttpHeaders(serde_json::Value);

#[Scalar(name = "HTTPHeaders")]
impl ScalarType for GraphqlHttpHeaders {
    fn parse(value: Value) -> InputValueResult<Self> {
        let value: serde_json::Value = value
            .try_into()
            .map_err(|error: serde_json::Error| InputValueError::custom(error.to_string()))?;
        if !value.is_object() {
            return Err(InputValueError::custom("expected HTTP header object"));
        }
        Ok(Self(value))
    }

    fn to_value(&self) -> Value {
        Value::try_from(self.0.clone()).unwrap_or(Value::Null)
    }
}

#[derive(Clone)]
struct GraphqlSpanMetadataScope(String);

#[Scalar(name = "SpanMetadataScope")]
impl ScalarType for GraphqlSpanMetadataScope {
    fn parse(value: Value) -> InputValueResult<Self> {
        let Value::String(value) = value else {
            return Err(InputValueError::expected_type(value));
        };
        Ok(Self(value))
    }
    fn to_value(&self) -> Value {
        Value::String(self.0.clone())
    }
}

#[derive(Clone)]
struct GraphqlSpanMetadataKind(String);

#[Scalar(name = "SpanMetadataKind")]
impl ScalarType for GraphqlSpanMetadataKind {
    fn parse(value: Value) -> InputValueResult<Self> {
        let Value::String(value) = value else {
            return Err(InputValueError::expected_type(value));
        };
        Ok(Self(value))
    }
    fn to_value(&self) -> Value {
        Value::String(self.0.clone())
    }
}

#[derive(Clone)]
struct GraphqlSpanMetadataValues(serde_json::Value);

#[Scalar(name = "SpanMetadataValues")]
impl ScalarType for GraphqlSpanMetadataValues {
    fn parse(value: Value) -> InputValueResult<Self> {
        let value: serde_json::Value = value
            .try_into()
            .map_err(|error: serde_json::Error| InputValueError::custom(error.to_string()))?;
        Ok(Self(value))
    }
    fn to_value(&self) -> Value {
        Value::try_from(self.0.clone()).unwrap_or(Value::Null)
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Enum)]
enum RunTraceSpanStatus {
    #[graphql(name = "FAILED")]
    Failed,
    #[graphql(name = "QUEUED")]
    Queued,
    #[graphql(name = "RUNNING")]
    Running,
    #[graphql(name = "COMPLETED")]
    Completed,
    #[graphql(name = "WAITING")]
    Waiting,
    #[graphql(name = "CANCELLED")]
    Cancelled,
    #[graphql(name = "SKIPPED")]
    Skipped,
}

#[derive(Clone, Copy, Eq, PartialEq, Enum)]
#[graphql(name = "StepOp")]
enum TraceStepOp {
    #[graphql(name = "INVOKE")]
    Invoke,
    #[graphql(name = "RUN")]
    Run,
    #[graphql(name = "SLEEP")]
    Sleep,
    #[graphql(name = "WAIT_FOR_EVENT")]
    WaitForEvent,
    #[graphql(name = "AI_GATEWAY")]
    AiGateway,
    #[graphql(name = "WAIT_FOR_SIGNAL")]
    WaitForSignal,
}

#[derive(Union)]
#[graphql(name = "StepInfo")]
enum TraceStepInfo {
    Invoke(InvokeStepInfo),
    Sleep(SleepStepInfo),
    WaitForEvent(WaitForEventStepInfo),
    WaitForSignal(WaitForSignalStepInfo),
    Run(RunStepInfo),
}

struct InvokeStepInfo {
    triggering_event_id: GraphqlUlid,
    function_id: String,
    timeout: GraphqlTime,
    return_event_id: Option<GraphqlUlid>,
    run_id: Option<GraphqlUlid>,
    timed_out: Option<bool>,
}
#[Object(name = "InvokeStepInfo")]
impl InvokeStepInfo {
    #[graphql(name = "triggeringEventID")]
    async fn triggering_event_id(&self) -> GraphqlUlid {
        self.triggering_event_id.clone()
    }
    #[graphql(name = "functionID")]
    async fn function_id(&self) -> &str {
        &self.function_id
    }
    async fn timeout(&self) -> GraphqlTime {
        self.timeout.clone()
    }
    #[graphql(name = "returnEventID")]
    async fn return_event_id(&self) -> Option<GraphqlUlid> {
        self.return_event_id.clone()
    }
    #[graphql(name = "runID")]
    async fn run_id(&self) -> Option<GraphqlUlid> {
        self.run_id.clone()
    }
    async fn timed_out(&self) -> Option<bool> {
        self.timed_out
    }
}

struct SleepStepInfo {
    sleep_until: GraphqlTime,
}
#[Object(name = "SleepStepInfo")]
impl SleepStepInfo {
    async fn sleep_until(&self) -> GraphqlTime {
        self.sleep_until.clone()
    }
}

struct WaitForEventStepInfo {
    event_name: String,
    expression: Option<String>,
    timeout: GraphqlTime,
    found_event_id: Option<GraphqlUlid>,
    timed_out: Option<bool>,
}
#[Object(name = "WaitForEventStepInfo")]
impl WaitForEventStepInfo {
    async fn event_name(&self) -> &str {
        &self.event_name
    }
    async fn expression(&self) -> Option<&str> {
        self.expression.as_deref()
    }
    async fn timeout(&self) -> GraphqlTime {
        self.timeout.clone()
    }
    #[graphql(name = "foundEventID")]
    async fn found_event_id(&self) -> Option<GraphqlUlid> {
        self.found_event_id.clone()
    }
    async fn timed_out(&self) -> Option<bool> {
        self.timed_out
    }
}

struct WaitForSignalStepInfo {
    signal: String,
    timeout: GraphqlTime,
    timed_out: Option<bool>,
}
#[Object(name = "WaitForSignalStepInfo")]
impl WaitForSignalStepInfo {
    async fn signal(&self) -> &str {
        &self.signal
    }
    async fn timeout(&self) -> GraphqlTime {
        self.timeout.clone()
    }
    async fn timed_out(&self) -> Option<bool> {
        self.timed_out
    }
}

struct RunStepInfo {
    step_type: Option<String>,
}
#[Object(name = "RunStepInfo")]
impl RunStepInfo {
    #[graphql(name = "type")]
    async fn step_type(&self) -> Option<&str> {
        self.step_type.as_deref()
    }
}

#[Object(name = "RunTraceSpan")]
impl RunTraceSpan {
    #[graphql(name = "runID")]
    async fn run_id(&self) -> GraphqlUlid {
        self.run_id.clone()
    }
    #[graphql(name = "spanID")]
    async fn span_id(&self) -> &str {
        &self.span_id
    }
    #[graphql(name = "traceID")]
    async fn trace_id(&self) -> &str {
        &self.trace_id
    }
    async fn name(&self) -> &str {
        &self.name
    }
    async fn status(&self) -> RunTraceSpanStatus {
        self.status
    }
    async fn attempts(&self) -> Option<i32> {
        self.attempts
    }
    async fn duration(&self) -> Option<i32> {
        self.duration
    }
    #[graphql(name = "outputID")]
    async fn output_id(&self) -> Option<&str> {
        self.output_id.as_deref()
    }
    async fn queued_at(&self) -> GraphqlTime {
        self.queued_at.clone()
    }
    async fn scheduled_at(&self) -> Option<GraphqlTime> {
        self.scheduled_at.clone()
    }
    async fn started_at(&self) -> Option<GraphqlTime> {
        self.started_at.clone()
    }
    async fn ended_at(&self) -> Option<GraphqlTime> {
        self.ended_at.clone()
    }
    async fn step_op(&self) -> Option<TraceStepOp> {
        self.step_op
    }
    async fn step_type(&self) -> &str {
        &self.step_type
    }
    async fn step_info(&self) -> Option<&TraceStepInfo> {
        self.step_info.as_ref()
    }
    #[graphql(name = "stepID")]
    async fn step_id(&self) -> Option<&str> {
        self.step_id.as_deref()
    }
    #[graphql(name = "groupID")]
    async fn group_id(&self) -> Option<&str> {
        self.group_id.as_deref()
    }
    async fn group_kind(&self) -> Option<&str> {
        self.group_kind.as_deref()
    }
    async fn origin(&self) -> Option<&str> {
        self.origin.as_deref()
    }
    async fn is_userland(&self) -> bool {
        self.is_userland
    }
    async fn userland_span(&self) -> Option<&UserlandSpan> {
        self.userland_span.as_ref()
    }
    async fn metadata(&self) -> &[RunTraceSpanMetadata] {
        &self.metadata
    }
    async fn response(&self) -> Option<&RunTraceSpanResponseInfo> {
        self.response.as_ref()
    }
    async fn skip_reason(&self) -> Option<&str> {
        self.skip_reason.as_deref()
    }
    #[graphql(name = "skipExistingRunID")]
    async fn skip_existing_run_id(&self) -> Option<&str> {
        self.skip_existing_run_id.as_deref()
    }
    #[graphql(name = "parentSpanID")]
    async fn parent_span_id(&self) -> Option<&str> {
        self.parent_span_id.as_deref()
    }
    #[graphql(name = "debugRunID")]
    async fn debug_run_id(&self) -> Option<GraphqlUlid> {
        self.debug_run_id.clone()
    }
    #[graphql(name = "debugSessionID")]
    async fn debug_session_id(&self) -> Option<GraphqlUlid> {
        self.debug_session_id.clone()
    }
    async fn is_root(&self) -> bool {
        self.is_root
    }
    async fn children_spans(&self) -> &[RunTraceSpan] {
        &self.children_spans
    }
}

#[Object]
impl FunctionRun {
    async fn id(&self) -> ID {
        ID::from(self.id.clone())
    }

    #[graphql(name = "functionID")]
    async fn function_id(&self) -> &str {
        &self.function_id
    }

    async fn function(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<Function>> {
        load_function_by_id(ctx.data::<SqlitePool>()?, &self.function_id).await
    }

    async fn event(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<Event>> {
        load_legacy_run_event(ctx.data::<SqlitePool>()?, &self.event_id.0).await
    }

    async fn events(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<Event>> {
        load_legacy_run_events(ctx.data::<SqlitePool>()?, &self.id, &self.event_id.0).await
    }

    async fn batch_created_at(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Option<GraphqlTime>> {
        load_legacy_batch_created_at(ctx.data::<SqlitePool>()?, &self.id).await
    }

    async fn status(&self) -> Option<FunctionRunStatus> {
        self.status
    }

    async fn waiting_for(&self) -> Option<StepEventWait> {
        // Go's legacy FunctionRun.WaitingFor resolver is intentionally nil.
        None
    }

    #[graphql(deprecation)]
    async fn pending_steps(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<i32>> {
        let Some(runtime) = ctx.data_opt::<GraphqlRuntimeContext>() else {
            return Ok(Some(0));
        };
        runtime.pending_steps(&self.id).await.map(Some)
    }

    async fn started_at(&self) -> Option<GraphqlTime> {
        Some(self.started_at.clone())
    }

    async fn finished_at(&self) -> Option<GraphqlTime> {
        self.finished_at.clone()
    }

    #[graphql(name = "batchID")]
    async fn batch_id(&self) -> Option<GraphqlUlid> {
        self.batch_id.clone()
    }

    async fn output(&self) -> Option<&str> {
        self.output.as_deref()
    }

    async fn history(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<RunHistoryItem>> {
        load_legacy_run_history(ctx.data::<SqlitePool>()?, &self.id).await
    }

    async fn history_item_output(
        &self,
        ctx: &Context<'_>,
        id: GraphqlUlid,
    ) -> async_graphql::Result<Option<String>> {
        load_legacy_history_item_output(ctx.data::<SqlitePool>()?, &id.0).await
    }

    #[graphql(name = "eventID")]
    async fn event_id(&self) -> ID {
        ID::from(self.event_id.0.clone())
    }

    async fn cron(&self) -> Option<&str> {
        self.cron.as_deref()
    }
}

#[Object(name = "RunHistoryItem")]
impl RunHistoryItem {
    async fn id(&self) -> GraphqlUlid {
        self.id.clone()
    }

    async fn attempt(&self) -> i32 {
        self.attempt
    }

    async fn created_at(&self) -> GraphqlTime {
        self.created_at.clone()
    }

    async fn function_version(&self) -> i32 {
        self.function_version
    }

    #[graphql(name = "groupID")]
    async fn group_id(&self) -> Option<Uuid> {
        self.group_id
    }

    async fn cancel(&self) -> Option<&RunHistoryCancel> {
        self.cancel.as_ref()
    }

    async fn result(&self) -> Option<&RunHistoryResult> {
        self.result.as_ref()
    }

    async fn sleep(&self) -> Option<&RunHistorySleep> {
        self.sleep.as_ref()
    }

    async fn step_name(&self) -> Option<&str> {
        self.step_name.as_deref()
    }

    async fn step_type(&self) -> Option<HistoryStepType> {
        self.step_type
    }

    #[graphql(name = "type")]
    async fn history_type(&self) -> &HistoryTypeValue {
        &self.kind
    }

    async fn url(&self) -> Option<&str> {
        self.url.as_deref()
    }

    async fn wait_for_event(&self) -> Option<&RunHistoryWaitForEvent> {
        self.wait_for_event.as_ref()
    }

    async fn wait_result(&self) -> Option<&RunHistoryWaitResult> {
        self.wait_result.as_ref()
    }

    async fn invoke_function(&self) -> Option<&RunHistoryInvokeFunction> {
        self.invoke_function.as_ref()
    }

    async fn invoke_function_result(&self) -> Option<&RunHistoryInvokeFunctionResult> {
        self.invoke_function_result.as_ref()
    }
}

#[Object(name = "RunHistoryCancel")]
impl RunHistoryCancel {
    #[graphql(name = "eventID")]
    async fn event_id(&self) -> Option<GraphqlUlid> {
        self.event_id.clone()
    }

    async fn expression(&self) -> Option<&str> {
        self.expression.as_deref()
    }

    #[graphql(name = "userID")]
    async fn user_id(&self) -> Option<Uuid> {
        self.user_id
    }
}

#[Object(name = "RunHistoryResult")]
impl RunHistoryResult {
    #[graphql(name = "durationMS")]
    async fn duration_ms(&self) -> i32 {
        self.duration_ms
    }

    async fn error_code(&self) -> Option<&str> {
        self.error_code.as_deref()
    }

    async fn framework(&self) -> Option<&str> {
        self.framework.as_deref()
    }

    async fn platform(&self) -> Option<&str> {
        self.platform.as_deref()
    }

    async fn sdk_language(&self) -> &str {
        &self.sdk_language
    }

    async fn sdk_version(&self) -> &str {
        &self.sdk_version
    }

    async fn size_bytes(&self) -> i32 {
        self.size_bytes
    }
}

#[Object(name = "RunHistorySleep")]
impl RunHistorySleep {
    async fn until(&self) -> GraphqlTime {
        self.until.clone()
    }
}

#[Object(name = "RunHistoryWaitForEvent")]
impl RunHistoryWaitForEvent {
    async fn event_name(&self) -> &str {
        &self.event_name
    }

    async fn expression(&self) -> Option<&str> {
        self.expression.as_deref()
    }

    async fn timeout(&self) -> GraphqlTime {
        self.timeout.clone()
    }
}

#[Object(name = "RunHistoryWaitResult")]
impl RunHistoryWaitResult {
    #[graphql(name = "eventID")]
    async fn event_id(&self) -> Option<GraphqlUlid> {
        self.event_id.clone()
    }

    async fn timeout(&self) -> bool {
        self.timeout
    }
}

#[Object(name = "RunHistoryInvokeFunction")]
impl RunHistoryInvokeFunction {
    #[graphql(name = "eventID")]
    async fn event_id(&self) -> GraphqlUlid {
        self.event_id.clone()
    }

    #[graphql(name = "functionID")]
    async fn function_id(&self) -> &str {
        &self.function_id
    }

    #[graphql(name = "correlationID")]
    async fn correlation_id(&self) -> &str {
        &self.correlation_id
    }

    async fn timeout(&self) -> GraphqlTime {
        self.timeout.clone()
    }
}

#[Object(name = "RunHistoryInvokeFunctionResult")]
impl RunHistoryInvokeFunctionResult {
    #[graphql(name = "eventID")]
    async fn event_id(&self) -> Option<GraphqlUlid> {
        self.event_id.clone()
    }

    #[graphql(name = "runID")]
    async fn run_id(&self) -> Option<GraphqlUlid> {
        self.run_id.clone()
    }

    async fn timeout(&self) -> bool {
        self.timeout
    }
}

/// An unfinished row is `RUNNING`; stored status labels are case-insensitive.
fn function_run_status(status: Option<&str>) -> async_graphql::Result<FunctionRunStatus> {
    let Some(status) = status else {
        return Ok(FunctionRunStatus::Running);
    };
    match status.to_ascii_lowercase().as_str() {
        "running" => Ok(FunctionRunStatus::Running),
        "scheduled" => Ok(FunctionRunStatus::Queued),
        "completed" => Ok(FunctionRunStatus::Completed),
        "failed" => Ok(FunctionRunStatus::Failed),
        "cancelled" => Ok(FunctionRunStatus::Cancelled),
        "skipped" => Ok(FunctionRunStatus::Skipped),
        _ => Err(Error::new(format!(
            "unsupported function run status: {status}"
        ))),
    }
}

async fn load_run(db: &SqlitePool, run_id: &str) -> async_graphql::Result<Option<FunctionRunV2>> {
    let parsed = Ulid::from_string(run_id)
        .map_err(|error| Error::new(format!("invalid run ID: {error}")))?;
    let row = sqlx::query(
        "SELECT run_id, trace_id, app_id, function_id, queued_at, started_at, ended_at, status,
                batch_id, cron_schedule
         FROM trace_runs WHERE run_id = ? LIMIT 1",
    )
    .bind(parsed.to_string())
    .fetch_optional(db)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };

    let stored_status: i64 = row.try_get("status")?;
    let status = trace_run_status(stored_status)?;
    let run_id: String = row.try_get("run_id")?;
    let app_id: String = row.try_get("app_id")?;
    let function_id: String = row.try_get("function_id")?;
    let trace_id: Vec<u8> = row.try_get("trace_id")?;
    let trace_id =
        String::from_utf8(trace_id).map_err(|_| Error::new("run trace ID is not valid UTF-8"))?;
    let queued_at = row.try_get::<i64, _>("queued_at")?;
    let started_at = row.try_get::<i64, _>("started_at")?;
    let ended_at = row.try_get::<i64, _>("ended_at")?;
    let batch_id = row.try_get::<Option<Vec<u8>>, _>("batch_id")?;
    let cron_schedule = row.try_get::<Option<String>, _>("cron_schedule")?;
    let batch_created_at = batch_id.and_then(|bytes| {
        <[u8; 16]>::try_from(bytes.as_slice())
            .ok()
            .map(Ulid::from_bytes)
            .and_then(|id| {
                i64::try_from(id.timestamp_ms())
                    .ok()
                    .and_then(DateTime::<Utc>::from_timestamp_millis)
                    .map(GraphqlTime)
            })
    });
    let trace = load_spans(db, &run_id, &trace_id).await?.into_iter().next();

    let queued_at = GraphqlTime(time_from_ms(queued_at)?);
    let started_at = if started_at > 0 {
        Some(GraphqlTime(time_from_ms(started_at)?))
    } else {
        None
    };
    let ended_at = if ended_at > 0 {
        Some(GraphqlTime(time_from_ms(ended_at)?))
    } else {
        None
    };

    Ok(Some(FunctionRunV2 {
        id: GraphqlUlid(run_id),
        app_id: Uuid::parse_str(&app_id)
            .map_err(|error| Error::new(format!("invalid run app ID: {error}")))?,
        trace_id,
        function_id,
        queued_at,
        started_at,
        ended_at,
        status,
        is_batch: batch_created_at.is_some(),
        batch_created_at,
        cron_schedule,
        trace,
    }))
}

const RUN_LIST_DEFAULT_PAGE_SIZE: i32 = 40;
const RUN_LIST_MAX_PAGE_SIZE: i32 = 400;
const RUN_LIST_SCAN_BATCH_SIZE: i64 = 128;
const DEV_ACCOUNT_ID: &str = "00000000-0000-4000-a000-000000000000";
const DEV_WORKSPACE_ID: &str = "00000000-0000-4000-b000-000000000000";

// Go's preview run route orders and filters queued/started runs using the
// executor.run span's exact timestamp. Spans are stored as either Rust's
// millisecond DATETIME integer or Go's UTC time string, so normalize both to
// epoch nanoseconds inside SQLite before applying keyset predicates.

fn default_runs_time_field() -> RunsV2OrderByField {
    RunsV2OrderByField::QueuedAt
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
struct RunsCursor {
    #[serde(default)]
    id: String,
    #[serde(default, rename = "c")]
    values: BTreeMap<String, RunsCursorValue>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
struct RunsCursorValue {
    #[serde(rename = "f")]
    field: String,
    #[serde(rename = "v")]
    value: i64,
    #[serde(default, rename = "ns", skip_serializing_if = "is_zero_i64")]
    nanosecond_remainder: i64,
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}

#[derive(Clone)]
struct RunListRow {
    run_id: String,
    account_id: String,
    workspace_id: String,
    app_id: String,
    function_id: String,
    trace_id: Vec<u8>,
    queued_at_ms: i64,
    started_at_ms: i64,
    root_started_at_ns: Option<i64>,
    ended_at_ms: i64,
    root_ended_at_ns: Option<i64>,
    status: i64,
    trigger_ids: Vec<u8>,
    batch_id: Option<Vec<u8>>,
    cron_schedule: Option<String>,
    has_ai: bool,
}

impl RunListRow {
    fn from_row(row: SqliteRow) -> async_graphql::Result<Self> {
        Ok(Self {
            run_id: row.try_get("run_id")?,
            account_id: row.try_get("account_id")?,
            workspace_id: row.try_get("workspace_id")?,
            app_id: row.try_get("app_id")?,
            function_id: row.try_get("function_id")?,
            trace_id: row.try_get("trace_id")?,
            queued_at_ms: row.try_get("queued_at")?,
            started_at_ms: row.try_get("started_at")?,
            root_started_at_ns: row.try_get("root_started_at_ns")?,
            ended_at_ms: row.try_get("ended_at")?,
            root_ended_at_ns: row.try_get("root_ended_at_ns")?,
            status: row.try_get("status")?,
            trigger_ids: row.try_get("trigger_ids")?,
            batch_id: row.try_get("batch_id")?,
            cron_schedule: row.try_get("cron_schedule")?,
            has_ai: row.try_get("has_ai")?,
        })
    }

    fn time(&self, field: RunsV2OrderByField, table_path: bool) -> i64 {
        match (field, table_path) {
            (RunsV2OrderByField::QueuedAt, true) => self.queued_at_ms,
            // Go's preview span reader derives both timestamps from the
            // executor.run root span's start_time.
            (RunsV2OrderByField::QueuedAt, false) => self.started_at_ms,
            (RunsV2OrderByField::StartedAt, _) => self.started_at_ms,
            (RunsV2OrderByField::EndedAt, _) => self.ended_at_ms,
        }
    }

    fn cursor(&self, order: &[RunsV2OrderBy], table_path: bool) -> async_graphql::Result<String> {
        let payload = self.cursor_payload(order, table_path);
        let bytes = serde_json::to_vec(&payload)
            .map_err(|error| Error::new(format!("could not encode run cursor: {error}")))?;
        Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    fn cursor_payload(&self, order: &[RunsV2OrderBy], table_path: bool) -> RunsCursor {
        let mut values = BTreeMap::new();
        for item in order {
            let field = run_cursor_field(item.field, table_path);
            values
                .entry(field.to_owned())
                .or_insert_with(|| RunsCursorValue {
                    field: field.to_owned(),
                    value: if table_path {
                        self.time(item.field, table_path)
                    } else {
                        let nanos = self.cursor_time_ns(item.field);
                        i64::try_from(nanos.div_euclid(1_000)).unwrap_or_else(|_| {
                            if nanos.is_negative() {
                                i64::MIN
                            } else {
                                i64::MAX
                            }
                        })
                    },
                    nanosecond_remainder: if table_path {
                        0
                    } else {
                        i64::try_from(self.cursor_time_ns(item.field).rem_euclid(1_000))
                            .unwrap_or(0)
                    },
                });
        }
        RunsCursor {
            id: self.run_id.clone(),
            values,
        }
    }

    fn after_cursor(&self, cursor: &RunsCursor, order: &[RunsV2OrderBy], table_path: bool) -> bool {
        if cursor.values.is_empty() {
            return true;
        }
        let mut compared = false;
        for item in order {
            let field = run_cursor_field(item.field, table_path);
            let Some(cursor_value) = cursor.values.get(field) else {
                continue;
            };
            compared = true;
            let (current, cursor_time) = if table_path {
                (
                    i128::from(self.time(item.field, table_path)),
                    i128::from(cursor_value.value),
                )
            } else {
                let nanosecond_remainder =
                    if (0..1_000).contains(&cursor_value.nanosecond_remainder) {
                        cursor_value.nanosecond_remainder
                    } else {
                        0
                    };
                (
                    self.cursor_time_ns(item.field),
                    i128::from(cursor_value.value) * 1_000 + i128::from(nanosecond_remainder),
                )
            };
            if current != cursor_time {
                return match item.direction {
                    RunsOrderByDirection::Asc => current > cursor_time,
                    RunsOrderByDirection::Desc => current < cursor_time,
                };
            }
        }
        !compared || self.run_id > cursor.id
    }

    fn cursor_time_ns(&self, field: RunsV2OrderByField) -> i128 {
        match field {
            RunsV2OrderByField::QueuedAt | RunsV2OrderByField::StartedAt => self
                .root_started_at_ns
                .map(i128::from)
                .unwrap_or_else(|| i128::from(self.started_at_ms) * 1_000_000),
            RunsV2OrderByField::EndedAt => self
                .root_ended_at_ns
                .map(i128::from)
                .unwrap_or_else(|| i128::from(self.ended_at_ms) * 1_000_000),
        }
    }

    fn root_started_at(&self) -> Option<DateTime<Utc>> {
        let timestamp_ns = self.root_started_at_ns?;
        DateTime::from_timestamp(
            timestamp_ns.div_euclid(1_000_000_000),
            u32::try_from(timestamp_ns.rem_euclid(1_000_000_000)).ok()?,
        )
    }

    fn root_ended_at(&self) -> Option<DateTime<Utc>> {
        let timestamp_ns = self.root_ended_at_ns?;
        DateTime::from_timestamp(
            timestamp_ns.div_euclid(1_000_000_000),
            u32::try_from(timestamp_ns.rem_euclid(1_000_000_000)).ok()?,
        )
    }

    fn into_function_run(self, table_path: bool) -> async_graphql::Result<FunctionRunV2> {
        let run_id = Ulid::from_string(&self.run_id)
            .map_err(|error| Error::new(format!("invalid trace run ID: {error}")))?;
        let app_id = Uuid::parse_str(&self.app_id)
            .map_err(|error| Error::new(format!("invalid trace run app ID: {error}")))?;
        let status = trace_run_status(self.status)?;
        let root_started_at = self.root_started_at();
        let root_ended_at = self.root_ended_at();
        let trace_id = String::from_utf8(self.trace_id)
            .map_err(|_| Error::new("run trace ID is not valid UTF-8"))?;
        let batch_id = self
            .batch_id
            .map(|bytes| {
                <[u8; 16]>::try_from(bytes.as_slice())
                    .map(Ulid::from_bytes)
                    .map_err(|_| Error::new("run batch ID is not a valid ULID"))
            })
            .transpose()?;
        let batch_created_at = batch_id.and_then(|id| {
            i64::try_from(id.timestamp_ms())
                .ok()
                .and_then(DateTime::<Utc>::from_timestamp_millis)
                .map(GraphqlTime)
        });
        let queued_at = GraphqlTime(if table_path {
            time_from_ms(self.queued_at_ms)?
        } else {
            root_started_at.unwrap_or(time_from_ms(self.started_at_ms)?)
        });
        let started_at = if table_path {
            (self.started_at_ms > 0)
                .then(|| time_from_ms(self.started_at_ms).map(GraphqlTime))
                .transpose()?
        } else {
            Some(GraphqlTime(
                root_started_at.unwrap_or(time_from_ms(self.started_at_ms)?),
            ))
        };
        let ended_at = if table_path {
            (self.ended_at_ms > 0)
                .then(|| time_from_ms(self.ended_at_ms).map(GraphqlTime))
                .transpose()?
        } else {
            root_ended_at
                .or_else(|| time_from_ms(self.ended_at_ms).ok())
                .map(GraphqlTime)
        };
        let _tenant = (self.account_id, self.workspace_id);
        let _has_ai = self.has_ai;
        Ok(FunctionRunV2 {
            id: GraphqlUlid(run_id.to_string()),
            app_id,
            trace_id,
            function_id: self.function_id,
            queued_at,
            started_at,
            ended_at,
            status,
            is_batch: batch_created_at.is_some(),
            batch_created_at,
            cron_schedule: self.cron_schedule,
            trace: None,
        })
    }
}

struct RunCelFilter {
    event: Vec<(String, Arc<CelProgram>)>,
    output: Vec<(String, Arc<CelProgram>)>,
    event_output: Vec<(String, Arc<CelProgram>)>,
}

impl RunCelFilter {
    fn parse(source: Option<&str>) -> async_graphql::Result<Self> {
        let mut filter = Self {
            event: Vec::new(),
            output: Vec::new(),
            event_output: Vec::new(),
        };
        for expression in source.unwrap_or_default().lines().map(str::trim) {
            if expression.is_empty() {
                continue;
            }
            let program = Arc::new(CelProgram::compile(expression).map_err(|error| {
                Error::new(format!("error parsing run CEL expression: {error}"))
            })?);
            let has_event = cel_references(expression, "event");
            let has_output =
                cel_references(expression, "output") || cel_references(expression, "error");
            match (has_event, has_output) {
                (true, true) => filter.event_output.push((expression.to_owned(), program)),
                (true, false) => filter.event.push((expression.to_owned(), program)),
                (false, true) => filter.output.push((expression.to_owned(), program)),
                (false, false) => {
                    return Err(Error::new(
                        "error parsing run CEL expression: expression has no supported predicates",
                    ));
                }
            }
        }
        if !source.unwrap_or_default().is_empty()
            && filter.event.is_empty()
            && filter.output.is_empty()
            && filter.event_output.is_empty()
        {
            return Err(Error::new(
                "error parsing run CEL expression: expression has no supported predicates",
            ));
        }
        Ok(filter)
    }

    fn has_event(&self) -> bool {
        !self.event.is_empty() || !self.event_output.is_empty()
    }

    fn has_output(&self) -> bool {
        !self.output.is_empty() || !self.event_output.is_empty()
    }

    fn is_empty(&self) -> bool {
        self.event.is_empty() && self.output.is_empty() && self.event_output.is_empty()
    }

    fn event_matches(&self, event: serde_json::Value, output: Option<&serde_json::Value>) -> bool {
        self.event
            .iter()
            .all(|(_, program)| run_cel_matches(program, "event", event.clone()))
            && self.event_output.iter().all(|(expression, program)| {
                run_cel_matches_event_output(program, expression, event.clone(), output)
            })
    }

    fn output_matches(&self, output: Option<&serde_json::Value>) -> bool {
        if self.output.is_empty() {
            return true;
        }
        let Some(output) = output else {
            return false;
        };
        self.output
            .iter()
            .all(|(expression, program)| run_cel_matches_output(program, expression, output))
    }
}

fn run_cel_matches_output(
    program: &CelProgram,
    expression: &str,
    output: &serde_json::Value,
) -> bool {
    let mut context = CelContext::default();
    let data = output.get("data").cloned().unwrap_or_else(|| {
        if output.get("error").is_some() {
            serde_json::Value::Null
        } else {
            output.clone()
        }
    });
    if cel_references(expression, "output") && context.add_variable("output", data).is_err() {
        return false;
    }
    if cel_references(expression, "error") {
        let error = output
            .get("error")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        if context.add_variable("error", error).is_err() {
            return false;
        }
    }
    matches!(program.execute(&context), Ok(CelValue::Bool(true)))
}

fn run_cel_matches_event_output(
    program: &CelProgram,
    expression: &str,
    event: serde_json::Value,
    output: Option<&serde_json::Value>,
) -> bool {
    let Some(output) = output else {
        return false;
    };
    let mut context = CelContext::default();
    if context.add_variable("event", event).is_err() {
        return false;
    }
    let data = output.get("data").cloned().unwrap_or_else(|| {
        if output.get("error").is_some() {
            serde_json::Value::Null
        } else {
            output.clone()
        }
    });
    if cel_references(expression, "output") && context.add_variable("output", data).is_err() {
        return false;
    }
    if cel_references(expression, "error") {
        let error = output
            .get("error")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        if context.add_variable("error", error).is_err() {
            return false;
        }
    }
    matches!(program.execute(&context), Ok(CelValue::Bool(true)))
}

fn cel_references(expression: &str, variable: &str) -> bool {
    let bytes = expression.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'\'' | b'"' => {
                let quote = bytes[index];
                index += 1;
                while index < bytes.len() {
                    if bytes[index] == b'\\' {
                        index = (index + 2).min(bytes.len());
                    } else if bytes[index] == quote {
                        index += 1;
                        break;
                    } else {
                        index += 1;
                    }
                }
            }
            b'/' if bytes.get(index + 1) == Some(&b'/') => {
                while index < bytes.len() && bytes[index] != b'\n' {
                    index += 1;
                }
            }
            byte if byte.is_ascii_alphabetic() || byte == b'_' => {
                let start = index;
                index += 1;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
                {
                    index += 1;
                }
                if &expression[start..index] == variable {
                    let mut next = index;
                    while next < bytes.len() && bytes[next].is_ascii_whitespace() {
                        next += 1;
                    }
                    if bytes.get(next) == Some(&b'.') {
                        return true;
                    }
                }
            }
            _ => index += 1,
        }
    }
    false
}

fn run_cel_matches(program: &CelProgram, variable: &str, value: serde_json::Value) -> bool {
    let mut context = CelContext::default();
    context
        .add_variable(variable, value)
        .is_ok_and(|()| matches!(program.execute(&context), Ok(CelValue::Bool(true))))
}

async fn load_runs_page(
    db: &SqlitePool,
    first: i32,
    after: Option<String>,
    mut order: Vec<RunsV2OrderBy>,
    filter: RunsFilterV2,
) -> async_graphql::Result<RunsV2Connection> {
    let page_size = if first > 0 && first < RUN_LIST_MAX_PAGE_SIZE {
        first
    } else {
        RUN_LIST_DEFAULT_PAGE_SIZE
    };
    let cursor = after
        .as_deref()
        .filter(|value| !value.is_empty())
        .and_then(|value| {
            base64::engine::general_purpose::STANDARD
                .decode(value)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<RunsCursor>(&bytes).ok())
        });
    let cel = RunCelFilter::parse(filter.query.as_deref())?;
    let time_field = filter.time_field.unwrap_or_else(default_runs_time_field);
    let table_path = time_field == RunsV2OrderByField::EndedAt
        && filter.query.as_deref().is_none_or(str::is_empty);
    // Go retains the first position for a field while its map assignment lets
    // the last duplicate direction win.
    let mut normalized_order: Vec<RunsV2OrderBy> = Vec::with_capacity(order.len());
    for item in order.drain(..) {
        if let Some(existing) = normalized_order
            .iter_mut()
            .find(|existing| existing.field == item.field)
        {
            existing.direction = item.direction;
        } else {
            normalized_order.push(item);
        }
    }
    order = normalized_order;
    if order.is_empty() && !table_path {
        order.push(RunsV2OrderBy {
            field: RunsV2OrderByField::QueuedAt,
            direction: RunsOrderByDirection::Desc,
        });
    }
    let until = filter.until.as_ref().map_or_else(Utc::now, |value| value.0);

    let sql_total = if cel.is_empty() {
        Some(count_runs_without_cel(db, &filter, time_field, until, table_path).await?)
    } else {
        None
    };
    let mut edges = Vec::new();
    if let Some(total_count) = sql_total {
        let mut query = run_list_query(table_path);
        append_run_list_filters(&mut query, &filter, time_field, until, table_path);
        if let Some(cursor) = cursor.as_ref() {
            append_run_cursor_predicate(&mut query, &order, cursor, table_path);
        }
        append_run_order(&mut query, &order, table_path);
        query.push(" LIMIT ").push_bind(i64::from(page_size) + 1);
        let rows = query.build().fetch_all(db).await?;
        // Go's table reader stops after `items` raw rows, so a full page is
        // reported as having a next page even when it happens to be final.
        let has_next_page = rows.len() >= page_size as usize;
        for row in rows {
            let run = RunListRow::from_row(row)?;
            if trace_run_status(run.status).is_err() {
                continue;
            }
            let cursor_value = run.cursor(&order, table_path)?;
            edges.push(FunctionRunV2Edge {
                node: run.into_function_run(table_path)?,
                cursor: cursor_value,
            });
            if edges.len() == page_size as usize {
                break;
            }
        }
        let start_cursor = edges.first().map(|edge| edge.cursor.clone());
        let end_cursor = edges.last().map(|edge| edge.cursor.clone());
        return Ok(RunsV2Connection {
            page_info: EventsPageInfo {
                has_next_page,
                has_previous_page: false,
                start_cursor,
                end_cursor,
            },
            edges,
            total_count: i32::try_from(total_count).unwrap_or(i32::MAX),
        });
    }

    let mut total_count = 0i64;
    let mut page_seen = 0i64;
    let mut scan_cursor: Option<RunsCursor> = None;
    loop {
        let mut query = run_list_query(table_path);
        append_run_list_filters(&mut query, &filter, time_field, until, table_path);
        if let Some(cursor) = scan_cursor.as_ref() {
            append_run_cursor_predicate(&mut query, &order, cursor, table_path);
        }
        append_run_order(&mut query, &order, table_path);
        query.push(" LIMIT ").push_bind(RUN_LIST_SCAN_BATCH_SIZE);
        let rows = query.build().fetch_all(db).await?;
        if rows.is_empty() {
            break;
        }
        let runs = rows
            .into_iter()
            .map(RunListRow::from_row)
            .collect::<async_graphql::Result<Vec<_>>>()?;
        let batch_cursor = runs
            .last()
            .map(|run| run.cursor_payload(&order, table_path));
        let event_values = if cel.has_event() {
            load_run_event_values(db, &runs).await?
        } else {
            HashMap::new()
        };
        let span_outputs = if cel.has_output() {
            load_run_span_outputs(db, &runs).await?
        } else {
            HashMap::new()
        };
        for run in &runs {
            let output = span_outputs.get(&run.run_id);
            if trace_run_status(run.status).is_err()
                || !cel.output_matches(output)
                || (cel.has_event() && !run_matches_event_filter(run, &cel, &event_values, output))
            {
                continue;
            }
            total_count += 1;
            if cursor
                .as_ref()
                .is_some_and(|cursor| !run.after_cursor(cursor, &order, table_path))
            {
                continue;
            }
            page_seen += 1;
            if edges.len() < page_size as usize {
                let cursor_value = run.cursor(&order, table_path)?;
                edges.push(FunctionRunV2Edge {
                    node: run.clone().into_function_run(table_path)?,
                    cursor: cursor_value,
                });
            }
        }
        scan_cursor = batch_cursor;
        if runs.len() < RUN_LIST_SCAN_BATCH_SIZE as usize {
            break;
        }
    }

    let start_cursor = edges.first().map(|edge| edge.cursor.clone());
    let end_cursor = edges.last().map(|edge| edge.cursor.clone());
    Ok(RunsV2Connection {
        page_info: EventsPageInfo {
            has_next_page: page_seen >= page_size as i64,
            has_previous_page: false,
            start_cursor,
            end_cursor,
        },
        edges,
        total_count: i32::try_from(total_count).unwrap_or(i32::MAX),
    })
}

fn span_time_ns_expression(alias: &str, column: &str) -> String {
    let timestamp = format!("{alias}.{column}");
    let fraction = format!("substr({timestamp}, instr({timestamp}, '.') + 1)");
    let fraction_digits = format!(
        "CASE WHEN instr({fraction}, ' ') > 0 THEN substr({fraction}, 1, instr({fraction}, ' ') - 1) ELSE {fraction} END"
    );
    format!(
        "CASE WHEN typeof({timestamp}) IN ('integer', 'real') THEN CAST({timestamp} AS INTEGER) * 1000000 ELSE CAST(strftime('%s', substr({timestamp}, 1, 19)) AS INTEGER) * 1000000000 + CASE WHEN instr({timestamp}, '.') > 0 THEN CAST(substr(({fraction_digits}) || '000000000', 1, 9) AS INTEGER) ELSE 0 END END"
    )
}

fn root_span_identity_predicates(alias: &str) -> String {
    format!(
        "{alias}.run_id = trace_runs.run_id AND {alias}.name = 'executor.run' AND {alias}.debug_run_id IS NULL AND {alias}.account_id = trace_runs.account_id AND {alias}.env_id = trace_runs.workspace_id AND {alias}.app_id = trace_runs.app_id AND {alias}.function_id = trace_runs.function_id"
    )
}

fn root_span_time_ns_expression(column: &str) -> String {
    let timestamp = span_time_ns_expression("root_span", column);
    let predicates = root_span_identity_predicates("root_span");
    format!("(SELECT MIN({timestamp}) FROM spans AS root_span WHERE {predicates})")
}

fn root_span_aggregate_end_ns_expression() -> String {
    let end_time = span_time_ns_expression("end_span", "end_time");
    let root_predicates = root_span_identity_predicates("root_span");
    format!(
        "(SELECT MAX({end_time}) FROM spans AS end_span WHERE end_span.run_id = trace_runs.run_id AND end_span.dynamic_span_id = (SELECT root_span.dynamic_span_id FROM spans AS root_span WHERE {root_predicates} ORDER BY root_span.start_time ASC LIMIT 1) AND end_span.debug_run_id IS NULL AND end_span.account_id = trace_runs.account_id AND end_span.env_id = trace_runs.workspace_id AND end_span.app_id = trace_runs.app_id AND end_span.function_id = trace_runs.function_id)"
    )
}

fn run_list_query(table_path: bool) -> QueryBuilder<Sqlite> {
    let mut query = QueryBuilder::<Sqlite>::new(
        "SELECT run_id, account_id, workspace_id, app_id, function_id, trace_id,
                queued_at, started_at, ended_at, status, trigger_ids,
                batch_id, cron_schedule, has_ai, ",
    );
    if table_path {
        query.push("NULL AS root_started_at_ns, NULL AS root_ended_at_ns");
    } else {
        let started_at_ns = root_span_time_ns_expression("start_time");
        let ended_at_ns = root_span_aggregate_end_ns_expression();
        query
            .push(&started_at_ns)
            .push(" AS root_started_at_ns, ")
            .push(&ended_at_ns)
            .push(" AS root_ended_at_ns");
    }
    query.push(" FROM trace_runs");
    query
}

async fn count_runs_without_cel(
    db: &SqlitePool,
    filter: &RunsFilterV2,
    time_field: RunsV2OrderByField,
    until: DateTime<Utc>,
    table_path: bool,
) -> async_graphql::Result<i64> {
    let mut query = QueryBuilder::<Sqlite>::new("SELECT COUNT(*) FROM trace_runs");
    append_run_list_filters(&mut query, filter, time_field, until, table_path);
    let row = query.build().fetch_one(db).await?;
    row.try_get(0).map_err(Into::into)
}

fn append_run_list_filters(
    query: &mut QueryBuilder<Sqlite>,
    filter: &RunsFilterV2,
    time_field: RunsV2OrderByField,
    until: DateTime<Utc>,
    table_path: bool,
) {
    query
        .push(" WHERE account_id = ")
        .push_bind(DEV_ACCOUNT_ID)
        .push(" AND workspace_id = ")
        .push_bind(DEV_WORKSPACE_ID)
        .push(" AND status <> 600");
    if table_path {
        query
            .push(" AND ")
            .push(run_time_column(time_field, table_path))
            .push(" >= ")
            .push_bind(filter.from.0.timestamp_millis())
            .push(" AND ")
            .push(run_time_column(time_field, table_path))
            .push(" < ")
            .push_bind(until.timestamp_millis());
    } else {
        // Go applies this root-span upper bound on every preview span route,
        // including ended_at and CEL queries.
        let started_at_ns = root_span_time_ns_expression("start_time");
        query
            .push(" AND ")
            .push(&started_at_ns)
            .push(" <= ")
            .push_bind(datetime_unix_nanos(until));
        if time_field == RunsV2OrderByField::EndedAt {
            // The span aggregate applies an inclusive window to MAX(end_time),
            // while queued/started use the inclusive root start window.
            let ended_at_ns = root_span_aggregate_end_ns_expression();
            query
                .push(" AND ")
                .push(&ended_at_ns)
                .push(" >= ")
                .push_bind(datetime_unix_nanos(filter.from.0))
                .push(" AND ")
                .push(&ended_at_ns)
                .push(" <= ")
                .push_bind(datetime_unix_nanos(until));
        } else {
            query
                .push(" AND ")
                .push(&started_at_ns)
                .push(" >= ")
                .push_bind(datetime_unix_nanos(filter.from.0));
        }
    }
    if let Some(app_ids) = filter.app_ids.as_ref().filter(|ids| !ids.is_empty()) {
        query.push(" AND app_id IN (");
        let mut values = query.separated(", ");
        for id in app_ids {
            values.push_bind(id.to_string());
        }
        values.push_unseparated(")");
    }
    if let Some(function_ids) = filter.function_ids.as_ref().filter(|ids| !ids.is_empty()) {
        query.push(" AND function_id IN (");
        let mut values = query.separated(", ");
        for id in function_ids {
            values.push_bind(id.to_string());
        }
        values.push_unseparated(")");
    }
    if let Some(statuses) = filter.status.as_ref().filter(|values| !values.is_empty()) {
        let statuses = statuses
            .iter()
            .filter_map(|status| function_run_status_code(*status))
            .collect::<Vec<_>>();
        if !statuses.is_empty() {
            query.push(" AND status IN (");
            let mut values = query.separated(", ");
            for status in statuses {
                values.push_bind(status);
            }
            values.push_unseparated(")");
        }
    }
    if !table_path {
        query.push(
            " AND EXISTS(SELECT 1 FROM spans WHERE spans.run_id = trace_runs.run_id
             AND spans.name = 'executor.run' AND spans.debug_run_id IS NULL
             AND spans.account_id = trace_runs.account_id
             AND spans.env_id = trace_runs.workspace_id
             AND spans.app_id = trace_runs.app_id
             AND spans.function_id = trace_runs.function_id",
        );
        if let Some(is_deferred) = filter.is_deferred {
            query.push(if is_deferred {
                " AND spans.is_deferred = 1"
            } else {
                " AND spans.is_deferred IS NULL"
            });
        }
        query.push(")");
    }
}

fn run_time_column(field: RunsV2OrderByField, table_path: bool) -> &'static str {
    match (field, table_path) {
        (RunsV2OrderByField::QueuedAt, true) => "queued_at",
        (RunsV2OrderByField::QueuedAt, false) | (RunsV2OrderByField::StartedAt, _) => "started_at",
        (RunsV2OrderByField::EndedAt, true) => "ended_at",
        (RunsV2OrderByField::EndedAt, false) => "ended_at",
    }
}

fn run_time_expression(field: RunsV2OrderByField, table_path: bool) -> String {
    match (field, table_path) {
        (RunsV2OrderByField::QueuedAt | RunsV2OrderByField::StartedAt, false) => {
            root_span_time_ns_expression("start_time")
        }
        (RunsV2OrderByField::EndedAt, false) => root_span_aggregate_end_ns_expression(),
        _ => run_time_column(field, table_path).to_owned(),
    }
}

fn datetime_unix_nanos(value: DateTime<Utc>) -> i64 {
    value
        .timestamp()
        .saturating_mul(1_000_000_000)
        .saturating_add(i64::from(value.timestamp_subsec_nanos()))
}

fn run_cursor_field(field: RunsV2OrderByField, table_path: bool) -> &'static str {
    match (field, table_path) {
        (RunsV2OrderByField::QueuedAt, true) => "queued_at",
        (RunsV2OrderByField::StartedAt, true) => "started_at",
        (RunsV2OrderByField::EndedAt, true) => "ended_at",
        (RunsV2OrderByField::QueuedAt | RunsV2OrderByField::StartedAt, false) => "start_time",
        (RunsV2OrderByField::EndedAt, false) => "end_time",
    }
}

fn append_run_order(query: &mut QueryBuilder<Sqlite>, order: &[RunsV2OrderBy], table_path: bool) {
    query.push(" ORDER BY ");
    if order.is_empty() {
        query.push("run_id ASC");
        return;
    }
    let mut first = true;
    for item in order {
        if !first {
            query.push(", ");
        }
        first = false;
        let expression = run_time_expression(item.field, table_path);
        query.push(&expression).push(match item.direction {
            RunsOrderByDirection::Asc => " ASC",
            RunsOrderByDirection::Desc => " DESC",
        });
    }
    query.push(", run_id ASC");
}

fn append_run_cursor_predicate(
    query: &mut QueryBuilder<Sqlite>,
    order: &[RunsV2OrderBy],
    cursor: &RunsCursor,
    table_path: bool,
) {
    let mut seen = HashSet::new();
    let entries = order
        .iter()
        .filter_map(|item| {
            let field = run_cursor_field(item.field, table_path);
            if !seen.insert(field) {
                return None;
            }
            cursor.values.get(field).map(|value| {
                let expression = run_time_expression(item.field, table_path);
                let bound = if table_path {
                    value.value
                } else {
                    let ns = if (0..1_000).contains(&value.nanosecond_remainder) {
                        value.nanosecond_remainder
                    } else {
                        0
                    };
                    value.value.saturating_mul(1_000).saturating_add(ns)
                };
                (expression, item.direction, bound)
            })
        })
        .collect::<Vec<_>>();
    if entries.is_empty() {
        return;
    }

    query.push(" AND (");
    for index in 0..entries.len() {
        if index > 0 {
            query.push(" OR ");
        }
        query.push("(");
        for (expression, _, bound) in entries.iter().take(index) {
            query
                .push(expression)
                .push(" = ")
                .push_bind(*bound)
                .push(" AND ");
        }
        let (expression, direction, bound) = &entries[index];
        query
            .push(expression)
            .push(match direction {
                RunsOrderByDirection::Asc => " > ",
                RunsOrderByDirection::Desc => " < ",
            })
            .push_bind(*bound)
            .push(")");
    }
    if !cursor.id.is_empty() {
        if !entries.is_empty() {
            query.push(" OR ");
        }
        query.push("(");
        for (expression, _, bound) in &entries {
            query
                .push(expression)
                .push(" = ")
                .push_bind(*bound)
                .push(" AND ");
        }
        query.push("run_id > ").push_bind(&cursor.id).push(")");
    }
    query.push(")");
}

fn function_run_status_code(status: FunctionRunStatus) -> Option<i64> {
    match status {
        FunctionRunStatus::Queued => Some(100),
        FunctionRunStatus::Running => Some(200),
        FunctionRunStatus::Completed => Some(300),
        FunctionRunStatus::Failed => Some(400),
        FunctionRunStatus::Cancelled => Some(500),
        // Go ignores SKIPPED in this filter and its unfiltered root query
        // still excludes skipped runs.
        FunctionRunStatus::Skipped => None,
    }
}

async fn load_run_event_values(
    db: &SqlitePool,
    runs: &[RunListRow],
) -> async_graphql::Result<HashMap<String, Vec<serde_json::Value>>> {
    let mut ids = HashSet::new();
    for run in runs {
        let raw = String::from_utf8_lossy(&run.trigger_ids);
        ids.extend(
            raw.split(',')
                .filter_map(|value| Ulid::from_string(value).ok()),
        );
    }
    let ids = ids.into_iter().collect::<Vec<_>>();
    let mut events: HashMap<String, Vec<serde_json::Value>> = HashMap::new();
    for chunk in ids.chunks(128) {
        let mut query = QueryBuilder::<Sqlite>::new(
            "SELECT internal_id, event_id, event_name, event_data, event_user, event_v, event_ts
             FROM events WHERE ((account_id IS NULL AND workspace_id IS NULL)
               OR (account_id = ",
        );
        query
            .push_bind(DEV_ACCOUNT_ID)
            .push(" AND workspace_id = ")
            .push_bind(DEV_WORKSPACE_ID)
            .push(")) AND internal_id IN (");
        let mut values = query.separated(", ");
        for id in chunk {
            values.push_bind(id.to_bytes().to_vec());
        }
        values.push_unseparated(")");
        let rows = query.build().fetch_all(db).await?;
        for row in rows {
            let internal_id: Vec<u8> = row.try_get("internal_id")?;
            let Ok(bytes) = <[u8; 16]>::try_from(internal_id.as_slice()) else {
                continue;
            };
            let internal_id = Ulid::from_bytes(bytes).to_string();
            let event_id: String = row.try_get("event_id")?;
            let event_name: String = row.try_get("event_name")?;
            let event_data: String = row.try_get("event_data")?;
            let event_user: Option<String> = row.try_get("event_user")?;
            let event_v: Option<String> = row.try_get("event_v")?;
            let event_ts: String = row.try_get("event_ts")?;
            let Ok(data) = serde_json::from_str::<serde_json::Value>(&event_data) else {
                continue;
            };
            let user = event_user
                .as_deref()
                .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
                .unwrap_or_else(|| serde_json::json!({}));
            let timestamp = parse_event_time(&event_ts)
                .map(|time| time.timestamp_millis())
                .unwrap_or_default();
            let mut event = serde_json::json!({
                "id": event_id,
                "name": event_name,
                "data": data,
                "ts": timestamp,
            });
            if let Some(version) = event_v.filter(|value| !value.is_empty()) {
                event["v"] = version.into();
            }
            if user.as_object().is_some_and(|value| !value.is_empty()) {
                event["user"] = user;
            }
            events.entry(internal_id).or_default().push(event);
        }
    }
    Ok(events)
}

async fn load_run_span_outputs(
    db: &SqlitePool,
    runs: &[RunListRow],
) -> async_graphql::Result<HashMap<String, serde_json::Value>> {
    let mut outputs = HashMap::new();
    for chunk in runs.chunks(128) {
        let mut query = QueryBuilder::<Sqlite>::new(
            "SELECT run_id, output FROM spans
             WHERE debug_run_id IS NULL AND output IS NOT NULL
               AND account_id = ",
        );
        query
            .push_bind(DEV_ACCOUNT_ID)
            .push(" AND env_id = ")
            .push_bind(DEV_WORKSPACE_ID)
            .push(" AND run_id IN (");
        let mut values = query.separated(", ");
        for run in chunk {
            values.push_bind(&run.run_id);
        }
        values.push_unseparated(
            ") ORDER BY run_id ASC,
               CASE WHEN COALESCE(
                 CAST(json_extract(attributes, '$.\"_inngest.is.function.output\"') AS TEXT),
                 CAST(json_extract(attributes, '$.\"is.function.output\"') AS TEXT),
                 '') IN ('true', '1')
                 THEN 0 ELSE 1 END ASC,
               end_time DESC",
        );
        let rows = query.build().fetch_all(db).await?;
        for row in rows {
            let run_id: String = row.try_get("run_id")?;
            if outputs.contains_key(&run_id) {
                continue;
            }
            let raw: String = row.try_get("output")?;
            let value =
                serde_json::from_str::<serde_json::Value>(&raw).unwrap_or(serde_json::Value::Null);
            outputs.insert(run_id, value);
        }
    }
    Ok(outputs)
}

fn run_matches_event_filter(
    run: &RunListRow,
    cel: &RunCelFilter,
    event_values: &HashMap<String, Vec<serde_json::Value>>,
    output: Option<&serde_json::Value>,
) -> bool {
    let raw = String::from_utf8_lossy(&run.trigger_ids);
    raw.split(',')
        .filter_map(|value| Ulid::from_string(value).ok())
        .any(|id| {
            event_values.get(&id.to_string()).is_some_and(|events| {
                events
                    .iter()
                    .any(|event| cel.event_matches(event.clone(), output))
            })
        })
}

#[derive(serde::Deserialize)]
struct EventCursor {
    #[serde(default, rename = "ID")]
    id: String,
}

fn decode_event_cursor(encoded: &str) -> async_graphql::Result<Ulid> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|error| Error::new(format!("error decoding eventsV2 cursor: {error}")))?;
    let cursor: EventCursor = serde_json::from_slice(&bytes)
        .map_err(|error| Error::new(format!("error decoding eventsV2 cursor: {error}")))?;
    Ulid::from_string(&cursor.id)
        .map_err(|error| Error::new(format!("error parsing eventsV2 cursor: {error}")))
}

fn encode_event_cursor(id: &str) -> async_graphql::Result<String> {
    let cursor = serde_json::json!({"ID": id});
    Ok(base64::engine::general_purpose::STANDARD.encode(
        serde_json::to_vec(&cursor)
            .map_err(|error| Error::new(format!("could not encode eventsV2 cursor: {error}")))?,
    ))
}

fn append_event_filters(query: &mut QueryBuilder<Sqlite>, filter: &EventsFilter) {
    if let Some(names) = filter
        .event_names
        .as_ref()
        .filter(|names| !names.is_empty())
    {
        query.push(" AND event_name IN (");
        let mut separated = query.separated(", ");
        for name in names {
            separated.push_bind(name);
        }
        separated.push_unseparated(")");
    }
    if !filter.include_internal_events {
        query.push(" AND event_name NOT LIKE 'inngest/%'");
    }
}

fn sqlite_time(value: &DateTime<Utc>) -> String {
    value.naive_utc().format("%Y-%m-%d %H:%M:%S%.f").to_string()
}

#[derive(serde::Serialize)]
struct LegacyRawEvent<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<&'a str>,
    name: &'a str,
    data: &'a serde_json::Value,
    #[serde(rename = "ts", skip_serializing_if = "Option::is_none")]
    timestamp: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    v: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user: Option<&'a serde_json::Value>,
}

async fn load_legacy_event(db: &SqlitePool, id: Ulid) -> async_graphql::Result<Event> {
    let row = sqlx::query(
        "SELECT CAST(internal_id AS BLOB) AS internal_id,
                event_id, event_name, CAST(event_data AS TEXT) AS event_data,
                CAST(event_user AS TEXT) AS event_user, event_v,
                CAST(event_ts AS TEXT) AS event_ts,
                CAST(received_at AS TEXT) AS received_at
         FROM events WHERE internal_id = ? LIMIT 1",
    )
    .bind(id.to_bytes().as_slice())
    .fetch_optional(db)
    .await?
    .ok_or_else(|| Error::new("event not found"))?;
    legacy_event_from_row(row, false, true, false)
}

fn legacy_event_from_row(
    row: SqliteRow,
    use_received_at: bool,
    include_root_fields: bool,
    external_ulid_id: bool,
) -> async_graphql::Result<Event> {
    let internal_id: Vec<u8> = row.try_get("internal_id")?;
    let internal_id = <[u8; 16]>::try_from(internal_id.as_slice())
        .map(Ulid::from_bytes)
        .map_err(|_| Error::new("stored event internal ID is not a ULID"))?;
    let external_id: String = row.try_get("event_id")?;
    let id = if external_ulid_id {
        Ulid::from_string(&external_id)
            .map_err(|error| Error::new(format!("stored event ID is not a ULID: {error}")))?
    } else {
        internal_id
    };
    let name: String = row.try_get("event_name")?;
    let data_json: String = row.try_get("event_data")?;
    let data: serde_json::Value = serde_json::from_str(&data_json)
        .map_err(|error| Error::new(format!("stored event data is invalid: {error}")))?;
    if !data.is_null() && !data.is_object() {
        return Err(Error::new("stored event data is not an object"));
    }
    let user_json: String = row.try_get("event_user")?;
    let user: serde_json::Value = serde_json::from_str(&user_json)
        .map_err(|error| Error::new(format!("stored event user is invalid: {error}")))?;
    if !user.is_null() && !user.is_object() {
        return Err(Error::new("stored event user is not an object"));
    }
    let event_version: Option<String> = row.try_get("event_v")?;
    let event_version = event_version.filter(|version| !version.is_empty());
    let event_ts: String = row.try_get("event_ts")?;
    let timestamp_ms = if let Ok(value) = event_ts.parse::<i64>() {
        value
    } else {
        parse_db_time(&event_ts)
            .ok_or_else(|| Error::new("stored event timestamp is invalid"))?
            .timestamp_millis()
    };
    let effective_timestamp = if timestamp_ms == 0 {
        i64::try_from(id.timestamp_ms())
            .map_err(|_| Error::new("event ID timestamp is out of range"))?
    } else {
        timestamp_ms
    };
    let user = user
        .as_object()
        .filter(|value| !value.is_empty())
        .map(|_| &user);
    let external_id_ref = (!external_id.is_empty()).then_some(external_id.as_str());
    let version_ref = event_version.as_deref();
    let raw = serde_json::to_string(&LegacyRawEvent {
        id: external_id_ref,
        name: &name,
        data: &data,
        timestamp: (timestamp_ms != 0).then_some(timestamp_ms),
        v: version_ref,
        user,
    })
    .map_err(|error| Error::new(format!("could not serialize raw event: {error}")))?;
    let payload = serde_json::to_string(&data)
        .map_err(|error| Error::new(format!("could not serialize event payload: {error}")))?;
    let created_at = if use_received_at {
        let received_at: String = row.try_get("received_at")?;
        parse_db_time(&received_at)
            .ok_or_else(|| Error::new("stored event received_at timestamp is invalid"))?
    } else {
        time_from_ms(effective_timestamp)?
    };
    Ok(Event {
        id: GraphqlUlid(id.to_string()),
        external_id: if include_root_fields {
            external_id_ref.map(str::to_owned)
        } else {
            None
        },
        name,
        created_at: GraphqlTime(created_at),
        payload,
        raw: include_root_fields.then_some(raw),
    })
}

async fn load_legacy_function_run(
    db: &SqlitePool,
    run_id: Ulid,
) -> async_graphql::Result<Option<FunctionRun>> {
    let row = sqlx::query(
        "SELECT run.run_id, run.function_id, run.event_id, run.run_started_at, run.cron,
                finish.status AS finish_status,
                finish.output AS finish_output, finish.created_at AS finish_created_at,
                run.batch_id
         FROM function_runs run
         LEFT JOIN function_finishes finish ON finish.run_id = run.run_id
         WHERE run.run_id = ? LIMIT 1",
    )
    .bind(run_id.to_bytes().as_slice())
    .fetch_optional(db)
    .await?;
    row.map(function_run_from_row).transpose()
}

async fn load_direct_function_run(
    db: &SqlitePool,
    run_id: Ulid,
    function_id: &str,
) -> async_graphql::Result<Option<FunctionRun>> {
    let row = sqlx::query(
        "SELECT run.run_id, run.function_id, run.event_id, run.run_started_at, run.cron,
                finish.status AS finish_status,
                finish.output AS finish_output, finish.created_at AS finish_created_at,
                run.batch_id
         FROM function_runs run
         LEFT JOIN function_finishes finish ON finish.run_id = run.run_id
         WHERE run.run_id = ? AND run.function_id = ? AND run.workspace_id = ? LIMIT 1",
    )
    .bind(run_id.to_bytes().as_slice())
    .bind(function_id)
    .bind(DEV_WORKSPACE_ID)
    .fetch_optional(db)
    .await?;
    row.map(function_run_from_row).transpose()
}

async fn load_legacy_function_runs(
    db: &SqlitePool,
    event_id: &str,
) -> async_graphql::Result<Vec<FunctionRun>> {
    let event_id = Ulid::from_string(event_id)
        .map_err(|error| Error::new(format!("invalid event ID: {error}")))?;
    let rows = sqlx::query(
        "SELECT run.run_id, run.function_id, run.event_id, run.run_started_at, run.cron,
                finish.status AS finish_status,
                finish.output AS finish_output, finish.created_at AS finish_created_at,
                run.batch_id
         FROM function_runs run
         LEFT JOIN function_finishes finish ON finish.run_id = run.run_id
         WHERE run.event_id = ?",
    )
    .bind(event_id.to_bytes().as_slice())
    .fetch_all(db)
    .await?;
    rows.into_iter().map(function_run_from_row).collect()
}

async fn load_legacy_run_event(
    db: &SqlitePool,
    event_id: &str,
) -> async_graphql::Result<Option<Event>> {
    let parsed = Ulid::from_string(event_id)
        .map_err(|error| Error::new(format!("invalid event ID: {error}")))?;
    let row = sqlx::query(
        "SELECT CAST(internal_id AS BLOB) AS internal_id,
                event_id, event_name, CAST(event_data AS TEXT) AS event_data,
                CAST(event_user AS TEXT) AS event_user, event_v,
                CAST(event_ts AS TEXT) AS event_ts,
                CAST(received_at AS TEXT) AS received_at
         FROM events WHERE internal_id = ? LIMIT 1",
    )
    .bind(parsed.to_bytes().as_slice())
    .fetch_optional(db)
    .await?;
    row.map(|row| legacy_event_from_row(row, true, false, false))
        .transpose()
}

async fn load_legacy_run_events(
    db: &SqlitePool,
    run_id: &str,
    fallback_event_id: &str,
) -> async_graphql::Result<Vec<Event>> {
    let batch_result = sqlx::query_scalar::<_, Vec<u8>>(
        "SELECT CAST(event_ids AS BLOB) FROM event_batches WHERE run_id = ? LIMIT 1",
    )
    .bind(run_id)
    .fetch_optional(db)
    .await;
    let batch_event_ids = match batch_result {
        Ok(Some(event_ids)) => event_ids,
        // The Go resolver treats any batch lookup error like a missing batch,
        // and suppresses a fallback event lookup error as an empty list.
        Ok(None) | Err(_) => {
            return Ok(load_legacy_run_event(db, fallback_event_id)
                .await
                .ok()
                .flatten()
                .into_iter()
                .collect());
        }
    };
    let encoded = String::from_utf8_lossy(&batch_event_ids);
    // The Go SQLite converter skips malformed IDs when constructing the
    // domain batch, so keep that behavior here as well.
    let event_ids: Vec<Ulid> = encoded
        .split(',')
        .filter_map(|value| Ulid::from_string(value).ok())
        .collect();

    // Keep Go's GetEventsByInternalIDs query shape: it asks SQLite for the
    // full set of event IDs without adding an application-level sort.
    let mut query = QueryBuilder::<Sqlite>::new(
        "SELECT CAST(internal_id AS BLOB) AS internal_id,
                event_id, event_name, CAST(event_data AS TEXT) AS event_data,
                CAST(event_user AS TEXT) AS event_user, event_v,
                CAST(event_ts AS TEXT) AS event_ts,
                CAST(received_at AS TEXT) AS received_at
         FROM events WHERE internal_id IN (",
    );
    let mut separated = query.separated(", ");
    for event_id in &event_ids {
        separated.push_bind(event_id.to_bytes().to_vec());
    }
    separated.push_unseparated(")");
    let rows = query.build().fetch_all(db).await?;
    rows.into_iter()
        .map(|row| legacy_event_from_row(row, true, false, false))
        .collect()
}

async fn load_legacy_events(db: &SqlitePool) -> async_graphql::Result<Vec<Event>> {
    let newest = Utc::now();
    let oldest = newest - chrono::Duration::hours(1);
    let rows = sqlx::query(
        "SELECT CAST(internal_id AS BLOB) AS internal_id,
                event_id, event_name, CAST(event_data AS TEXT) AS event_data,
                CAST(event_user AS TEXT) AS event_user, event_v,
                CAST(event_ts AS TEXT) AS event_ts,
                CAST(received_at AS TEXT) AS received_at
         FROM events
         WHERE account_id = ? AND workspace_id = ?
           AND received_at >= ? AND received_at <= ?
           AND event_name NOT LIKE 'inngest/%'
         ORDER BY internal_id DESC
         LIMIT ?",
    )
    .bind(DEV_ACCOUNT_ID)
    .bind(DEV_WORKSPACE_ID)
    .bind(sqlite_time(&oldest))
    .bind(sqlite_time(&newest))
    .bind(i64::from(MAX_EVENTS))
    .fetch_all(db)
    .await?;

    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let external_id: String = row.try_get("event_id")?;
        // The Go resolver uses EventID as the returned ID and skips rows for
        // which that legacy field is not a ULID.
        if Ulid::from_string(&external_id).is_err() {
            continue;
        }
        events.push(legacy_event_from_row(row, false, false, true)?);
    }
    events.sort_by(|left, right| right.id.0.cmp(&left.id.0));
    Ok(events)
}

async fn load_stream(
    db: &SqlitePool,
    query: StreamQuery,
) -> async_graphql::Result<Vec<StreamItem>> {
    if query.limit < 0 {
        return Err(Error::new("stream limit must not be negative"));
    }
    let after = query
        .after
        .as_ref()
        .map(|value| Ulid::from_string(value.as_str()))
        .transpose()
        .map_err(|error| Error::new(format!("invalid stream after ID: {error}")))?
        .unwrap_or_else(Ulid::nil);
    let before = query
        .before
        .as_ref()
        .map(|value| Ulid::from_string(value.as_str()))
        .transpose()
        .map_err(|error| Error::new(format!("invalid stream before ID: {error}")))?
        .unwrap_or_else(|| {
            let mut end = [0; 16];
            end[0] = b'Z';
            Ulid::from_bytes(end)
        });
    let include_internal_events = query.include_internal_events.unwrap_or(false);

    let rows = sqlx::query(
        "SELECT DISTINCT CAST(event.internal_id AS BLOB) AS internal_id,
                event.event_id, event.event_name,
                CAST(event.event_data AS TEXT) AS event_data,
                CAST(event.event_user AS TEXT) AS event_user, event.event_v,
                CAST(event.event_ts AS TEXT) AS event_ts,
                CAST(event.received_at AS TEXT) AS received_at
         FROM events AS event
         LEFT JOIN function_runs AS run ON run.event_id = event.internal_id
         WHERE event.internal_id > ? AND event.internal_id < ?
           AND (
             run.run_id IS NOT NULL
             OR CASE WHEN event.event_name LIKE 'inngest/%' THEN 1 ELSE 0 END = ?
           )
         ORDER BY event.internal_id DESC
         LIMIT ?",
    )
    .bind(after.to_bytes().as_slice())
    .bind(before.to_bytes().as_slice())
    .bind(i64::from(include_internal_events))
    .bind(i64::from(query.limit))
    .fetch_all(db)
    .await?;

    let mut event_ids = Vec::with_capacity(rows.len());
    for row in &rows {
        let id: Vec<u8> = row.try_get("internal_id")?;
        let id = <[u8; 16]>::try_from(id.as_slice())
            .map_err(|_| Error::new("stored event internal ID is not a ULID"))?;
        event_ids.push(id);
    }
    let mut runs_by_event = HashMap::<[u8; 16], Vec<FunctionRun>>::new();
    if !event_ids.is_empty() {
        let mut runs_query = QueryBuilder::<Sqlite>::new(
            "SELECT run.run_id, run.function_id, run.event_id, run.run_started_at, run.cron,
                    finish.status AS finish_status,
                    finish.output AS finish_output, finish.created_at AS finish_created_at,
                    run.batch_id
             FROM function_runs run
             LEFT JOIN function_finishes finish ON finish.run_id = run.run_id
             WHERE run.event_id IN (",
        );
        let mut separated = runs_query.separated(", ");
        for event_id in &event_ids {
            separated.push_bind(event_id.to_vec());
        }
        separated.push_unseparated(")");
        let run_rows = runs_query.build().fetch_all(db).await?;
        let mut existing_functions = HashSet::new();
        for row in run_rows {
            let event_id: Vec<u8> = row.try_get("event_id")?;
            let event_id = <[u8; 16]>::try_from(event_id.as_slice())
                .map_err(|_| Error::new("stored run event ID is not a ULID"))?;
            let run = function_run_from_row(row)?;
            let function_exists = if existing_functions.contains(&run.function_id) {
                true
            } else if let Some(_function) = load_function_by_id(db, &run.function_id).await? {
                existing_functions.insert(run.function_id.clone());
                true
            } else {
                false
            };
            if function_exists {
                runs_by_event.entry(event_id).or_default().push(run);
            }
        }
    }

    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let internal_id: Vec<u8> = row.try_get("internal_id")?;
        let internal_id = <[u8; 16]>::try_from(internal_id.as_slice())
            .map(Ulid::from_bytes)
            .map_err(|_| Error::new("stored event internal ID is not a ULID"))?;
        let trigger: String = row.try_get("event_name")?;
        let timestamp = event_timestamp_ms(&row)?;
        let created_at = time_from_ms(timestamp)?;
        let mut run_items = runs_by_event
            .remove(&internal_id.to_bytes())
            .unwrap_or_default();
        let mut kind = StreamType::Event;
        let mut trigger = trigger;
        if let Some(cron) = run_items
            .iter()
            .find_map(|run| run.cron.as_deref().filter(|cron| !cron.is_empty()))
        {
            kind = StreamType::Cron;
            trigger = cron.to_owned();
        }
        items.push(StreamItem {
            id: ID::from(internal_id.to_string()),
            trigger,
            kind,
            created_at: GraphqlTime(created_at),
            runs: run_items.drain(..).map(Some).collect(),
            in_batch: false,
        });
    }

    items.sort_by(|left, right| right.created_at.0.cmp(&left.created_at.0));
    if items.len() > query.limit as usize {
        items.truncate(query.limit as usize);
    }
    Ok(items)
}

fn event_timestamp_ms(row: &SqliteRow) -> async_graphql::Result<i64> {
    let value: String = row.try_get("event_ts")?;
    if let Ok(timestamp) = value.parse::<i64>() {
        Ok(timestamp)
    } else {
        parse_db_time(&value)
            .map(|timestamp| timestamp.timestamp_millis())
            .ok_or_else(|| Error::new("stored event timestamp is invalid"))
    }
}

async fn load_legacy_batch_created_at(
    db: &SqlitePool,
    run_id: &str,
) -> async_graphql::Result<Option<GraphqlTime>> {
    let batch_id: Option<String> =
        sqlx::query_scalar("SELECT id FROM event_batches WHERE run_id = ? LIMIT 1")
            .bind(run_id)
            .fetch_optional(db)
            .await?;
    let Some(batch_id) = batch_id else {
        return Ok(None);
    };
    let batch_id = Ulid::from_string(&batch_id)
        .map_err(|error| Error::new(format!("stored event batch ID is invalid: {error}")))?;
    let timestamp_ms = i64::try_from(batch_id.timestamp_ms())
        .map_err(|_| Error::new("stored event batch timestamp is out of range"))?;
    Ok(Some(GraphqlTime(time_from_ms(timestamp_ms)?)))
}

async fn load_legacy_run_history(
    db: &SqlitePool,
    run_id: &str,
) -> async_graphql::Result<Vec<RunHistoryItem>> {
    let run_id = Ulid::from_string(run_id)
        .map_err(|error| Error::new(format!("invalid run ID: {error}")))?;
    let rows = sqlx::query(
        "SELECT id, created_at, function_version, group_id, type, attempt,
                cancel_request, result, sleep, step_name, step_type, url,
                wait_for_event, wait_result, invoke_function, invoke_function_result
         FROM history WHERE run_id = ? ORDER BY created_at ASC",
    )
    .bind(run_id.to_bytes().as_slice())
    .fetch_all(db)
    .await?;
    rows.into_iter().map(run_history_from_row).collect()
}

async fn load_legacy_history_item_output(
    db: &SqlitePool,
    history_id: &str,
) -> async_graphql::Result<Option<String>> {
    let history_id = Ulid::from_string(history_id)
        .map_err(|error| Error::new(format!("invalid history ID: {error}")))?;
    let row = sqlx::query("SELECT result FROM history WHERE id = ? LIMIT 1")
        .bind(history_id.to_bytes().as_slice())
        .fetch_optional(db)
        .await?
        .ok_or_else(|| Error::new("not found"))?;
    let raw: Option<String> = row.try_get("result")?;
    let Some(raw) = raw else {
        return Err(Error::new("not found"));
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return Ok(None);
    };
    if value.is_null() {
        // Go's encoding/json treats a top-level null into the result struct as
        // a successful no-op, leaving Result.Output at its zero value.
        return Ok(Some(String::new()));
    }
    let Ok(result) = serde_json::from_value::<StoredHistoryOutput>(value) else {
        return Ok(None);
    };
    Ok(Some(result.output.unwrap_or_default()))
}

fn run_history_from_row(row: SqliteRow) -> async_graphql::Result<RunHistoryItem> {
    let id: Vec<u8> = row.try_get("id")?;
    let id = <[u8; 16]>::try_from(id.as_slice())
        .map(Ulid::from_bytes)
        .map_err(|_| Error::new("stored history ID is not a ULID"))?;
    let created_at: String = row.try_get("created_at")?;
    let created_at = parse_db_time(&created_at)
        .ok_or_else(|| Error::new("stored history created_at timestamp is invalid"))?;
    let function_version: i64 = row.try_get("function_version")?;
    let attempt: i64 = row.try_get("attempt")?;
    let kind: String = row.try_get("type")?;
    let kind = history_type_from_str(&kind)?;
    let group_id: Option<String> = row.try_get("group_id")?;
    let step_name: Option<String> = row.try_get("step_name")?;
    let step_type: Option<String> = row.try_get("step_type")?;
    let url: Option<String> = row.try_get("url")?;
    let cancel_request: Option<String> = row.try_get("cancel_request")?;
    let result: Option<String> = row.try_get("result")?;
    let sleep: Option<String> = row.try_get("sleep")?;
    let wait_for_event: Option<String> = row.try_get("wait_for_event")?;
    let wait_result: Option<String> = row.try_get("wait_result")?;
    let invoke_function: Option<String> = row.try_get("invoke_function")?;
    let invoke_function_result: Option<String> = row.try_get("invoke_function_result")?;
    Ok(RunHistoryItem {
        id: GraphqlUlid(id.to_string()),
        attempt: i32::try_from(attempt)
            .map_err(|_| Error::new("stored history attempt is out of range"))?,
        created_at: GraphqlTime(created_at),
        function_version: i32::try_from(function_version)
            .map_err(|_| Error::new("stored function version is out of range"))?,
        group_id: group_id.and_then(|value| Uuid::parse_str(&value).ok()),
        kind,
        cancel: decode_history_cancel(cancel_request.as_deref()),
        result: decode_history_result(result.as_deref()),
        sleep: decode_history_sleep(sleep.as_deref()),
        step_name,
        step_type: step_type.as_deref().and_then(history_step_type_from_str),
        url,
        wait_for_event: decode_history_wait_for_event(wait_for_event.as_deref()),
        wait_result: decode_history_wait_result(wait_result.as_deref()),
        invoke_function: decode_history_invoke_function(invoke_function.as_deref()),
        invoke_function_result: decode_history_invoke_function_result(
            invoke_function_result.as_deref(),
        ),
    })
}

fn decode_optional_json<T: DeserializeOwned>(raw: Option<&str>) -> Option<T> {
    let raw = raw?;
    let value = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    if value.is_null() {
        return None;
    }
    serde_json::from_value(value).ok()
}

fn decode_history_cancel(raw: Option<&str>) -> Option<RunHistoryCancel> {
    let value: StoredHistoryCancel = decode_optional_json(raw)?;
    Some(RunHistoryCancel {
        event_id: value
            .event_id
            .and_then(|event_id| Ulid::from_string(&event_id).ok())
            .map(|event_id| GraphqlUlid(event_id.to_string())),
        expression: value.expression,
        user_id: value
            .user_id
            .and_then(|user_id| Uuid::parse_str(&user_id).ok()),
    })
}

fn decode_history_result(raw: Option<&str>) -> Option<RunHistoryResult> {
    let value: StoredHistoryResult = decode_optional_json(raw)?;
    Some(RunHistoryResult {
        duration_ms: value.duration_ms,
        error_code: value.error_code,
        framework: value.framework,
        platform: value.platform,
        sdk_language: value.sdk_language,
        sdk_version: value.sdk_version,
        size_bytes: value.size_bytes,
    })
}

fn decode_history_sleep(raw: Option<&str>) -> Option<RunHistorySleep> {
    let value: StoredHistorySleep = decode_optional_json(raw)?;
    Some(RunHistorySleep {
        until: GraphqlTime(parse_db_time(&value.until)?),
    })
}

fn decode_history_wait_for_event(raw: Option<&str>) -> Option<RunHistoryWaitForEvent> {
    let value: StoredHistoryWaitForEvent = decode_optional_json(raw)?;
    Some(RunHistoryWaitForEvent {
        event_name: value.event_name,
        expression: value.expression,
        timeout: GraphqlTime(parse_db_time(&value.timeout)?),
    })
}

fn decode_history_wait_result(raw: Option<&str>) -> Option<RunHistoryWaitResult> {
    let value: StoredHistoryWaitResult = decode_optional_json(raw)?;
    Some(RunHistoryWaitResult {
        event_id: value
            .event_id
            .and_then(|event_id| Ulid::from_string(&event_id).ok())
            .map(|event_id| GraphqlUlid(event_id.to_string())),
        timeout: value.timeout,
    })
}

fn decode_history_invoke_function(raw: Option<&str>) -> Option<RunHistoryInvokeFunction> {
    let value: StoredHistoryInvokeFunction = decode_optional_json(raw)?;
    Some(RunHistoryInvokeFunction {
        event_id: GraphqlUlid(Ulid::from_string(&value.event_id).ok()?.to_string()),
        function_id: value.function_id,
        correlation_id: value.correlation_id,
        timeout: GraphqlTime(parse_db_time(&value.timeout)?),
    })
}

fn decode_history_invoke_function_result(
    raw: Option<&str>,
) -> Option<RunHistoryInvokeFunctionResult> {
    let value: StoredHistoryInvokeFunctionResult = decode_optional_json(raw)?;
    Some(RunHistoryInvokeFunctionResult {
        event_id: value
            .event_id
            .and_then(|event_id| Ulid::from_string(&event_id).ok())
            .map(|event_id| GraphqlUlid(event_id.to_string())),
        run_id: value
            .run_id
            .and_then(|run_id| Ulid::from_string(&run_id).ok())
            .map(|run_id| GraphqlUlid(run_id.to_string())),
        timeout: value.timeout,
    })
}

fn history_type_from_str(value: &str) -> async_graphql::Result<HistoryTypeValue> {
    match value {
        "FunctionCancelled"
        | "FunctionCompleted"
        | "FunctionFailed"
        | "FunctionScheduled"
        | "FunctionStarted"
        | "FunctionStatusUpdated"
        | "None"
        | "StepCompleted"
        | "StepErrored"
        | "StepFailed"
        | "StepScheduled"
        | "StepSleeping"
        | "StepStarted"
        | "StepWaiting"
        | "StepInvoking"
        | "FunctionSkipped" => Ok(HistoryTypeValue(value.to_owned())),
        _ => Err(Error::new(format!("unsupported history type: {value}"))),
    }
}

fn history_step_type_from_str(value: &str) -> Option<HistoryStepType> {
    match value.to_ascii_lowercase().as_str() {
        "run" => Some(HistoryStepType::Run),
        "send" => Some(HistoryStepType::Send),
        "sleep" => Some(HistoryStepType::Sleep),
        "wait" => Some(HistoryStepType::Wait),
        _ => None,
    }
}

fn function_run_from_row(row: SqliteRow) -> async_graphql::Result<FunctionRun> {
    let run_bytes: Vec<u8> = row.try_get("run_id")?;
    let run_bytes = <[u8; 16]>::try_from(run_bytes.as_slice())
        .map_err(|_| Error::new("stored function run ID is not a ULID"))?;
    let run_id = Ulid::from_bytes(run_bytes);
    let function_id: String = row.try_get("function_id")?;
    let event_bytes: Vec<u8> = row.try_get("event_id")?;
    let event_bytes = <[u8; 16]>::try_from(event_bytes.as_slice())
        .map_err(|_| Error::new("stored function run event ID is not a ULID"))?;
    let event_id = Ulid::from_bytes(event_bytes).to_string();
    let started_at: String = row.try_get("run_started_at")?;
    let started_at = parse_db_time(&started_at)
        .ok_or_else(|| Error::new("stored function run start time is invalid"))?;
    let status: Option<String> = row.try_get("finish_status")?;
    let status = Some(function_run_status(status.as_deref())?);
    let output: Option<String> = row.try_get("finish_output")?;
    let finish_created_at: Option<String> = row.try_get("finish_created_at")?;
    let finished_at = finish_created_at
        .map(|value| {
            parse_db_time(&value)
                .ok_or_else(|| Error::new("stored function run finish time is invalid"))
                .map(GraphqlTime)
        })
        .transpose()?;
    let batch_bytes: Option<Vec<u8>> = row.try_get("batch_id")?;
    let batch_id = batch_bytes
        .map(|bytes| {
            <[u8; 16]>::try_from(bytes.as_slice())
                .map(Ulid::from_bytes)
                .map_err(|_| Error::new("stored function run batch ID is not a ULID"))
        })
        .transpose()?
        .map(|id| GraphqlUlid(id.to_string()));
    let cron: Option<String> = row.try_get("cron")?;
    Ok(FunctionRun {
        id: run_id.to_string(),
        function_id,
        event_id: GraphqlUlid(event_id),
        started_at: GraphqlTime(started_at),
        finished_at,
        batch_id,
        status,
        output,
        cron,
    })
}

async fn load_legacy_event_run_statuses(
    db: &SqlitePool,
    event_id: &str,
) -> async_graphql::Result<Vec<FunctionRunStatus>> {
    let event_id = Ulid::from_string(event_id)
        .map_err(|error| Error::new(format!("invalid event ID: {error}")))?;
    let rows: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT finish.status FROM function_runs run
         LEFT JOIN function_finishes finish ON finish.run_id = run.run_id
         WHERE run.event_id = ?",
    )
    .bind(event_id.to_bytes().as_slice())
    .fetch_all(db)
    .await?;
    rows.iter()
        .map(|status| function_run_status(status.as_deref()))
        .collect()
}

async fn load_event(db: &SqlitePool, id: &str) -> async_graphql::Result<Option<EventV2>> {
    let parsed =
        Ulid::from_string(id).map_err(|error| Error::new(format!("invalid event ID: {error}")))?;
    let row = sqlx::query(
        "SELECT CAST(internal_id AS BLOB) AS internal_id,
                CAST(workspace_id AS TEXT) AS workspace_id,
                source, CAST(source_id AS TEXT) AS source_id,
                CAST(received_at AS TEXT) AS received_at,
                event_id, event_name, CAST(event_data AS TEXT) AS event_data,
                event_v, CAST(event_ts AS TEXT) AS event_ts
         FROM events WHERE internal_id = ? LIMIT 1",
    )
    .bind(parsed.to_bytes().as_slice())
    .fetch_optional(db)
    .await?;
    row.map(event_from_row).transpose()
}

fn event_from_row(row: SqliteRow) -> async_graphql::Result<EventV2> {
    let raw_id: Vec<u8> = row.try_get("internal_id")?;
    let id = match <[u8; 16]>::try_from(raw_id.as_slice()) {
        Ok(bytes) => Ulid::from_bytes(bytes),
        Err(_) => {
            let text = String::from_utf8(raw_id)
                .map_err(|_| Error::new("event internal ID is not a ULID"))?;
            Ulid::from_string(&text)
                .map_err(|error| Error::new(format!("invalid event internal ID: {error}")))?
        }
    };
    let workspace_id: Option<String> = row.try_get("workspace_id")?;
    let workspace_id = workspace_id
        .filter(|value| !value.is_empty())
        .map(|value| {
            Uuid::parse_str(&value)
                .map_err(|error| Error::new(format!("invalid event workspace ID: {error}")))
        })
        .transpose()?
        .unwrap_or_else(Uuid::nil);
    let source_name: Option<String> = row.try_get("source")?;
    let source_id: Option<String> = row.try_get("source_id")?;
    let event_id: String = row.try_get("event_id")?;
    let name: String = row.try_get("event_name")?;
    let event_data: String = row.try_get("event_data")?;
    let event_data: serde_json::Value = serde_json::from_str(&event_data)
        .map_err(|error| Error::new(format!("invalid stored event data: {error}")))?;
    let event_data = if event_data.is_null() {
        serde_json::json!({})
    } else {
        event_data
    };
    let version: Option<String> = row.try_get("event_v")?;
    let version = version.filter(|value| !value.is_empty());
    let received_at: String = row.try_get("received_at")?;
    let received_at = parse_event_time(&received_at)?;
    let event_ts: String = row.try_get("event_ts")?;
    let occurred_at = parse_event_time(&event_ts)?;
    let raw_id = if event_id.is_empty() {
        id.to_string()
    } else {
        event_id.clone()
    };
    let raw = serde_json::to_string(&serde_json::json!({
        "data": event_data,
        "id": raw_id,
        "name": name,
        "ts": occurred_at.timestamp_millis(),
        "v": version,
    }))
    .map_err(|error| Error::new(format!("could not serialize raw event: {error}")))?;
    Ok(EventV2 {
        workspace_id,
        id: GraphqlUlid(id.to_string()),
        // The Go resolver exposes a pointer even when the external ID is empty.
        idempotency_key: Some(event_id),
        name,
        occurred_at: GraphqlTime(occurred_at),
        raw,
        received_at: GraphqlTime(received_at),
        source: source_id.map(|id| EventSource {
            id,
            name: Some(source_name.unwrap_or_default()),
        }),
        version,
    })
}

fn parse_event_time(value: &str) -> async_graphql::Result<DateTime<Utc>> {
    if let Ok(ms) = value.parse::<i64>() {
        return time_from_ms(ms);
    }
    parse_db_time(value).ok_or_else(|| Error::new("stored event timestamp is invalid"))
}

async fn load_run_trigger(db: &SqlitePool, run_id: &str) -> async_graphql::Result<RunTraceTrigger> {
    let run = sqlx::query(
        "SELECT trigger_ids, batch_id, cron_schedule FROM trace_runs WHERE run_id = ? LIMIT 1",
    )
    .bind(run_id)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| Error::new("function run not found"))?;
    let raw_ids: Vec<u8> = run.try_get("trigger_ids")?;
    let raw_ids = String::from_utf8(raw_ids)
        .map_err(|error| Error::new(format!("run trigger IDs are not valid UTF-8: {error}")))?;
    let ids = raw_ids
        .split(',')
        .filter_map(|raw| Ulid::from_string(raw).ok())
        .collect::<Vec<_>>();
    let batch_bytes: Option<Vec<u8>> = run.try_get("batch_id")?;
    let batch_id = batch_bytes
        .map(|bytes| {
            <[u8; 16]>::try_from(bytes.as_slice())
                .map(Ulid::from_bytes)
                .map_err(|_| Error::new("run batch ID is not a valid ULID"))
        })
        .transpose()?;
    let cron: Option<String> = run.try_get("cron_schedule")?;

    let mut payloads = Vec::new();
    let mut event_names = Vec::new();
    let events = if ids.is_empty() {
        Vec::new()
    } else {
        // Go's GetEventsByInternalIDs uses an IN lookup without ORDER BY.
        // Keep payload ordering unspecified while preserving the trigger's
        // separate IDs list exactly.
        let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT event_name, event_data, event_user, event_v, event_ts, event_id
             FROM events WHERE internal_id IN (",
        );
        let mut values = query.separated(", ");
        for id in &ids {
            values.push_bind(id.to_bytes().to_vec());
        }
        values.push_unseparated(")");
        query.build().fetch_all(db).await?
    };
    for event in events {
        let name: String = event.try_get("event_name")?;
        let data: String = event.try_get("event_data")?;
        let user: String = event.try_get("event_user")?;
        let event_data: serde_json::Value = serde_json::from_str(&data)
            .map_err(|error| Error::new(format!("run trigger event data is invalid: {error}")))?;
        let event_user: serde_json::Value = serde_json::from_str(&user)
            .map_err(|error| Error::new(format!("run trigger event user is invalid: {error}")))?;
        let timestamp: String = event.try_get("event_ts")?;
        let timestamp_ms = parse_db_time(&timestamp)
            .ok_or_else(|| Error::new("run trigger event has an invalid timestamp"))?
            .timestamp_millis();
        let external_id: String = event.try_get("event_id")?;
        let version: Option<String> = event.try_get("event_v")?;
        #[derive(serde::Serialize)]
        struct TriggerPayload {
            #[serde(skip_serializing_if = "Option::is_none")]
            id: Option<String>,
            name: String,
            data: serde_json::Value,
            #[serde(skip_serializing_if = "Option::is_none")]
            ts: Option<i64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            v: Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            user: Option<serde_json::Map<String, serde_json::Value>>,
        }
        let user = event_user
            .as_object()
            .filter(|user| !user.is_empty())
            .cloned();
        if !event_data.is_object() {
            return Err(Error::new("run trigger event data is not an object"));
        }
        if !event_user.is_object() {
            return Err(Error::new("run trigger event user is not an object"));
        }
        payloads.push(
            serde_json::to_string(&TriggerPayload {
                id: (!external_id.is_empty()).then_some(external_id),
                name: name.clone(),
                data: event_data,
                ts: (timestamp_ms != 0).then_some(timestamp_ms),
                v: version.filter(|version| !version.is_empty()),
                user,
            })
            .map_err(|error| Error::new(format!("could not encode run trigger event: {error}")))?,
        );
        event_names.push(name);
    }

    let event_name = if cron.is_some() || event_names.is_empty() {
        None
    } else if batch_id.is_none() {
        event_names.first().cloned()
    } else {
        let first = &event_names[0];
        event_names
            .iter()
            .all(|name| name == first)
            .then(|| first.clone())
    };
    let timestamp_ms = ids
        .iter()
        .map(|id| id.timestamp_ms())
        .min()
        .and_then(|ms| i64::try_from(ms).ok())
        .unwrap_or(-62_135_596_800_000);

    Ok(RunTraceTrigger {
        event_name,
        ids: ids
            .into_iter()
            .map(|id| GraphqlUlid(id.to_string()))
            .collect(),
        payloads: payloads.into_iter().map(GraphqlBytes).collect(),
        timestamp: GraphqlTime(time_from_ms(timestamp_ms)?),
        is_batch: batch_id.is_some(),
        batch_id: batch_id.map(|id| GraphqlUlid(id.to_string())),
        cron,
    })
}

async fn load_run_event_name(
    db: &SqlitePool,
    run_id: &str,
) -> async_graphql::Result<Option<String>> {
    let run = sqlx::query(
        "SELECT trigger_ids, batch_id, cron_schedule FROM trace_runs WHERE run_id = ? LIMIT 1",
    )
    .bind(run_id)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| Error::new("function run not found"))?;
    let raw_ids: Vec<u8> = run.try_get("trigger_ids")?;
    let raw_ids = String::from_utf8(raw_ids)
        .map_err(|error| Error::new(format!("run trigger IDs are not valid UTF-8: {error}")))?;
    let ids = raw_ids
        .split(',')
        .filter_map(|raw| Ulid::from_string(raw).ok())
        .collect::<Vec<_>>();
    let is_batch = run.try_get::<Option<Vec<u8>>, _>("batch_id")?.is_some();
    let cron: Option<String> = run.try_get("cron_schedule")?;
    if cron.is_some() || ids.is_empty() {
        return Ok(None);
    }
    let mut query =
        sqlx::QueryBuilder::<Sqlite>::new("SELECT event_name FROM events WHERE internal_id IN (");
    let mut values = query.separated(", ");
    for id in &ids {
        values.push_bind(id.to_bytes().to_vec());
    }
    values.push_unseparated(")");
    let names: Vec<String> = query.build_query_scalar().fetch_all(db).await?;
    if names.is_empty() {
        return Ok(None);
    }
    if is_batch {
        let first = &names[0];
        Ok(names
            .iter()
            .all(|name| name == first)
            .then(|| first.clone()))
    } else {
        Ok(names.first().cloned())
    }
}

#[derive(Clone)]
struct StoredSpan {
    span_id: String,
    trace_id: String,
    dynamic_span_id: Option<String>,
    parent_span_id: Option<String>,
    name: String,
    start_time: String,
    end_time: String,
    attributes: serde_json::Value,
    status: Option<String>,
}

async fn load_spans(
    db: &SqlitePool,
    run_id: &str,
    expected_trace_id: &str,
) -> async_graphql::Result<Vec<RunTraceSpan>> {
    let rows = sqlx::query(
        "SELECT span_id, trace_id, dynamic_span_id, parent_span_id, name, start_time, end_time,
                attributes, status, debug_run_id, debug_session_id
         FROM spans WHERE run_id = ? ORDER BY start_time, span_id",
    )
    .bind(run_id)
    .fetch_all(db)
    .await?;
    let mut stored = rows
        .into_iter()
        .map(|row| {
            let attributes: Option<String> = row.try_get("attributes")?;
            let mut attributes = match attributes {
                Some(raw) => serde_json::from_str(&raw)
                    .map_err(|error| sqlx::Error::Decode(Box::new(error)))?,
                None => serde_json::json!({}),
            };
            let debug_run_id: Option<String> = row.try_get("debug_run_id")?;
            let debug_session_id: Option<String> = row.try_get("debug_session_id")?;
            if let Some(attributes) = attributes.as_object_mut() {
                if let Some(debug_run_id) = debug_run_id {
                    attributes.insert("debug.run.id".to_owned(), debug_run_id.into());
                }
                if let Some(debug_session_id) = debug_session_id {
                    attributes.insert("debug.session.id".to_owned(), debug_session_id.into());
                }
            }
            Ok(StoredSpan {
                span_id: row.try_get("span_id")?,
                trace_id: row.try_get("trace_id")?,
                dynamic_span_id: row.try_get("dynamic_span_id")?,
                parent_span_id: row.try_get("parent_span_id")?,
                name: row.try_get("name")?,
                start_time: row.try_get("start_time")?,
                end_time: row.try_get("end_time")?,
                attributes,
                status: row.try_get("status")?,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?;
    let root_debug_ids = stored
        .iter()
        .find(|span| span.parent_span_id.is_none())
        .map(|root| {
            (
                root.attributes
                    .get("debug.run.id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
                root.attributes
                    .get("debug.session.id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
            )
        });
    if let Some((debug_run_id, debug_session_id)) = root_debug_ids {
        for span in &mut stored {
            let Some(attributes) = span.attributes.as_object_mut() else {
                continue;
            };
            if let Some(debug_run_id) = &debug_run_id {
                attributes
                    .entry("debug.run.id".to_owned())
                    .or_insert_with(|| debug_run_id.clone().into());
            }
            if let Some(debug_session_id) = &debug_session_id {
                attributes
                    .entry("debug.session.id".to_owned())
                    .or_insert_with(|| debug_session_id.clone().into());
            }
        }
    }
    if stored.iter().any(|span| span.trace_id != expected_trace_id) {
        return Err(Error::new("run spans do not share the run trace ID"));
    }
    let roots = stored
        .iter()
        .filter(|span| span.parent_span_id.is_none())
        .collect::<Vec<_>>();
    if roots.len() > 1 {
        return Err(Error::new("run has multiple trace roots"));
    }
    roots
        .first()
        .map(|root| build_span(root, &stored, run_id))
        .transpose()
        .map(|root| root.into_iter().collect())
}

fn build_span(
    span: &StoredSpan,
    all: &[StoredSpan],
    run_id: &str,
) -> async_graphql::Result<RunTraceSpan> {
    let start = parse_db_time(&span.start_time)
        .ok_or_else(|| Error::new("run span has an invalid start time"))?;
    let status_label = span
        .attributes
        .get("dynamic.status")
        .and_then(serde_json::Value::as_str)
        .or(span.status.as_deref())
        .unwrap_or("Running");
    let mut status = trace_span_status(status_label)?;
    let stored_end = parse_db_time(&span.end_time);
    let mut end = matches!(
        status,
        RunTraceSpanStatus::Completed
            | RunTraceSpanStatus::Cancelled
            | RunTraceSpanStatus::Failed
            | RunTraceSpanStatus::Skipped
    )
    .then_some(stored_end)
    .flatten();
    let step_op = span
        .attributes
        .get("step.op")
        .and_then(serde_json::Value::as_str)
        .and_then(|op| match op {
            "StepRun" | "StepError" | "StepFailed" => Some(TraceStepOp::Run),
            "Sleep" => Some(TraceStepOp::Sleep),
            "WaitForEvent" => Some(TraceStepOp::WaitForEvent),
            "WaitForSignal" => Some(TraceStepOp::WaitForSignal),
            "InvokeFunction" => Some(TraceStepOp::Invoke),
            "AIGateway" => Some(TraceStepOp::AiGateway),
            _ => None,
        });
    let step_type = span
        .attributes
        .get("step.type")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    let step_info = match step_op {
        Some(TraceStepOp::Run) => Some(TraceStepInfo::Run(RunStepInfo { step_type })),
        Some(TraceStepOp::Sleep) => span
            .attributes
            .get("step.sleep_until_ms")
            .and_then(serde_json::Value::as_i64)
            .and_then(DateTime::<Utc>::from_timestamp_millis)
            .map(|sleep_until| {
                TraceStepInfo::Sleep(SleepStepInfo {
                    sleep_until: GraphqlTime(sleep_until),
                })
            }),
        Some(TraceStepOp::WaitForEvent) => {
            let event_name = span
                .attributes
                .get("step.event_name")
                .and_then(serde_json::Value::as_str);
            let timeout = span
                .attributes
                .get("step.timeout_ms")
                .and_then(serde_json::Value::as_i64)
                .and_then(DateTime::<Utc>::from_timestamp_millis);
            match (event_name, timeout) {
                (Some(event_name), Some(timeout)) => {
                    let found_event_id = span
                        .attributes
                        .get("step.found_event_id")
                        .and_then(serde_json::Value::as_str)
                        .map(|event_id| {
                            Ulid::from_string(event_id)
                                .map(|_| GraphqlUlid(event_id.to_owned()))
                                .map_err(|error| {
                                    Error::new(format!(
                                        "run span has an invalid found event ID: {error}"
                                    ))
                                })
                        })
                        .transpose()?;
                    Some(TraceStepInfo::WaitForEvent(WaitForEventStepInfo {
                        event_name: event_name.to_owned(),
                        expression: span
                            .attributes
                            .get("step.expression")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned),
                        timeout: GraphqlTime(timeout),
                        found_event_id,
                        timed_out: span
                            .attributes
                            .get("step.timed_out")
                            .and_then(serde_json::Value::as_bool),
                    }))
                }
                _ => None,
            }
        }
        Some(TraceStepOp::WaitForSignal) => {
            let signal = span
                .attributes
                .get("step.signal")
                .and_then(serde_json::Value::as_str);
            let timeout = span
                .attributes
                .get("step.timeout_ms")
                .and_then(serde_json::Value::as_i64)
                .and_then(DateTime::<Utc>::from_timestamp_millis);
            match (signal, timeout) {
                (Some(signal), Some(timeout)) => {
                    Some(TraceStepInfo::WaitForSignal(WaitForSignalStepInfo {
                        signal: signal.to_owned(),
                        timeout: GraphqlTime(timeout),
                        timed_out: span
                            .attributes
                            .get("step.timed_out")
                            .and_then(serde_json::Value::as_bool),
                    }))
                }
                _ => None,
            }
        }
        Some(TraceStepOp::Invoke) => {
            let function_id = span_string_attribute(&span.attributes, "step.invoke.function.id")?;
            let triggering_event_id =
                span_ulid_attribute(&span.attributes, "step.invoke.trigger.event.id")?;
            let timeout = span_time_attribute(&span.attributes, "step.wait.expiry")?;
            match (function_id, triggering_event_id, timeout) {
                (Some(function_id), Some(triggering_event_id), Some(timeout)) => {
                    Some(TraceStepInfo::Invoke(InvokeStepInfo {
                        triggering_event_id,
                        function_id: function_id.to_owned(),
                        timeout: GraphqlTime(timeout),
                        return_event_id: span_ulid_attribute(
                            &span.attributes,
                            "step.invoke.finish.event.id",
                        )?,
                        run_id: span_ulid_attribute(&span.attributes, "step.invoke.run.id")?,
                        timed_out: span_bool_attribute(&span.attributes, "step.wait.expired")?,
                    }))
                }
                _ => None,
            }
        }
        Some(TraceStepOp::AiGateway) | None => None,
    };
    if matches!(
        step_op,
        Some(TraceStepOp::WaitForEvent | TraceStepOp::WaitForSignal)
    ) && matches!(
        status,
        RunTraceSpanStatus::Queued | RunTraceSpanStatus::Running
    ) && span
        .attributes
        .get("step.timed_out")
        .and_then(serde_json::Value::as_bool)
        != Some(true)
        && span
            .attributes
            .get("step.found_event_id")
            .and_then(serde_json::Value::as_str)
            .is_none()
    {
        // Go renders an active wait as WAITING even though its raw persisted
        // span starts in the queue's Queued state.
        status = RunTraceSpanStatus::Waiting;
    }
    let metadata = build_span_metadata(span, all)?;
    let mut child_rows = all
        .iter()
        .filter(|candidate| {
            candidate.parent_span_id.as_deref() == Some(&span.span_id)
                && !matches!(candidate.name.as_str(), "metadata" | "executor.defer")
        })
        .collect::<Vec<_>>();
    if span.parent_span_id.is_none() && child_rows.iter().any(|child| is_wait_step_span(child)) {
        child_rows.retain(|child| !is_completed_empty_direct_execution_group(child, all));
    }
    let direct_execution_group = span.name == "executor.step.discovery"
        && span
            .attributes
            .get("direct.execution.group")
            .and_then(serde_json::Value::as_bool)
            == Some(true);
    if direct_execution_group {
        child_rows.sort_by(|left, right| {
            let attempt = |candidate: &StoredSpan| {
                candidate
                    .attributes
                    .get("step.attempt")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(i64::MAX)
            };
            attempt(left)
                .cmp(&attempt(right))
                .then_with(|| left.start_time.cmp(&right.start_time))
                .then_with(|| left.span_id.cmp(&right.span_id))
        });
    }
    let has_function_output = direct_execution_group
        && child_rows.iter().any(|child| {
            child
                .attributes
                .get("is.function.output")
                .and_then(serde_json::Value::as_bool)
                == Some(true)
        });
    let first_child_name = child_rows.first().map(|child| child.name.clone());
    let mut children_spans = if span.parent_span_id.is_none() {
        build_root_child_spans(&child_rows, all, run_id)?
    } else {
        child_rows
            .into_iter()
            .map(|child| build_span(child, all, run_id))
            .collect::<async_graphql::Result<Vec<_>>>()?
    };
    if span.parent_span_id.is_none() {
        let mut saw_finalization = false;
        children_spans.retain(|child| {
            if child.name != "Finalization" {
                return true;
            }
            if saw_finalization {
                false
            } else {
                saw_finalization = true;
                true
            }
        });
    }
    let mut duration = end.map(|end| {
        end.signed_duration_since(start)
            .num_milliseconds()
            .clamp(0, i64::from(i32::MAX)) as i32
    });
    let mut attempts = span
        .attributes
        .get("step.attempt")
        .or_else(|| span.attributes.get("attempt"))
        .and_then(serde_json::Value::as_i64)
        .and_then(|attempt| i32::try_from(attempt).ok());
    let mut name = span
        .attributes
        .get("step.name")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(&span.name)
        .to_owned();
    let queued_at = span
        .attributes
        .get("queued_at")
        .and_then(serde_json::Value::as_i64)
        .map(time_from_ms)
        .transpose()?
        .unwrap_or(start);

    let mut started_at = start;
    let mut output_id = span
        .attributes
        .get("output.id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    if direct_execution_group && !children_spans.is_empty() {
        let mut last_step_queue_time = queued_at;
        for (index, child) in children_spans.iter_mut().enumerate() {
            child.name = format!("Attempt {index}");
            child.queued_at = GraphqlTime(last_step_queue_time);
            status = child.status;
            end = child.ended_at.as_ref().map(|time| time.0);
            if index == 0 {
                started_at = child
                    .started_at
                    .as_ref()
                    .map(|time| time.0)
                    .unwrap_or(start);
            }
            if let Some(child_attempt) = child.attempts {
                attempts =
                    Some(attempts.map_or(child_attempt, |current| current.max(child_attempt)));
            }
            if let Some(child_end) = &child.ended_at {
                last_step_queue_time = child_end.0;
            }
        }
        if has_function_output {
            name = "Finalization".to_owned();
            // Go renders output from the Attempt children and avoids
            // duplicating it on the synthetic Finalization group.
            output_id = None;
        } else if span.name.starts_with("executor.")
            && let Some(first_child_name) = first_child_name
        {
            name = first_child_name;
        }
        duration = end.map(|end| {
            end.signed_duration_since(started_at)
                .num_milliseconds()
                .clamp(0, i64::from(i32::MAX)) as i32
        });
    }

    let is_userland = span_attribute(&span.attributes, "userland.inngest").is_some();
    let userland_span = if is_userland {
        let visible_attributes = span
            .attributes
            .as_object()
            .map(|attributes| {
                attributes
                    .iter()
                    .filter(|(key, _)| !key.starts_with("_inngest."))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect::<serde_json::Map<_, _>>()
            })
            .unwrap_or_default();
        Some(UserlandSpan {
            span_name: span_string_attribute(&span.attributes, "userland.name")?
                .map(str::to_owned)
                .or_else(|| Some(name.clone())),
            span_kind: span_string_attribute(&span.attributes, "userland.kind")?.map(str::to_owned),
            service_name: span_string_attribute(&span.attributes, "userland.service.name")?
                .map(str::to_owned),
            resource_attrs: span_string_attribute(
                &span.attributes,
                "userland.resource.attributes",
            )?
            .map(|value| GraphqlBytes(value.to_owned())),
            scope_name: span_string_attribute(&span.attributes, "userland.scope.name")?
                .map(str::to_owned),
            scope_version: span_string_attribute(&span.attributes, "userland.scope.version")?
                .map(str::to_owned),
            span_attrs: Some(GraphqlBytes(
                serde_json::to_string(&visible_attributes).map_err(|error| {
                    Error::new(format!("could not encode userland span attrs: {error}"))
                })?,
            )),
        })
    } else {
        None
    };
    let response = match (
        span_integer_attribute(&span.attributes, "response.status_code")?,
        span_attribute(&span.attributes, "response.headers"),
    ) {
        (Some(status_code), Some(headers)) => {
            let headers = serde_json::from_value::<BTreeMap<String, Vec<String>>>(headers.clone())
                .map_err(|error| {
                    Error::new(format!("run span response headers are invalid: {error}"))
                })?;
            Some(RunTraceSpanResponseInfo {
                status_code: i32::try_from(status_code).map_err(|error| {
                    Error::new(format!("run span response status is out of range: {error}"))
                })?,
                headers: GraphqlHttpHeaders(serde_json::to_value(headers).unwrap_or_default()),
            })
        }
        _ => None,
    };
    let step_type = if name == "Finalization" {
        "FINALIZATION".to_owned()
    } else if let Some(step_type) = span_string_attribute(&span.attributes, "step.run.type")?
        .or(span_string_attribute(
            &span.attributes,
            "sys.step.run.type",
        )?)
        .or(span_string_attribute(&span.attributes, "step.type")?)
    {
        step_type.to_owned()
    } else {
        step_op
            .map(trace_step_op_name)
            .unwrap_or_default()
            .to_owned()
    };

    Ok(RunTraceSpan {
        run_id: GraphqlUlid(run_id.to_owned()),
        span_id: span.span_id.clone(),
        trace_id: span.trace_id.clone(),
        name,
        status,
        attempts,
        duration,
        output_id,
        queued_at: GraphqlTime(queued_at),
        scheduled_at: span_time_attribute(&span.attributes, "scheduled_at")?.map(GraphqlTime),
        started_at: Some(GraphqlTime(started_at)),
        ended_at: end.map(GraphqlTime),
        step_op,
        step_type,
        step_info,
        step_id: span
            .attributes
            .get("step.id")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        group_id: span_string_attribute(&span.attributes, "sys.step.group.id")?.map(str::to_owned),
        group_kind: span_string_attribute(&span.attributes, "group.kind")?.map(str::to_owned),
        origin: span_string_attribute(&span.attributes, "step.origin")?.map(str::to_owned),
        is_userland,
        userland_span,
        metadata,
        response,
        skip_reason: span_string_attribute(&span.attributes, "run.skip_reason")?.map(str::to_owned),
        skip_existing_run_id: span_string_attribute(&span.attributes, "run.skip_existing_run_id")?
            .map(str::to_owned),
        parent_span_id: span.parent_span_id.clone(),
        debug_run_id: span_ulid_attribute(&span.attributes, "debug.run.id")?,
        debug_session_id: span_ulid_attribute(&span.attributes, "debug.session.id")?,
        is_root: span.parent_span_id.is_none(),
        children_spans,
    })
}

fn build_span_metadata(
    parent: &StoredSpan,
    all: &[StoredSpan],
) -> async_graphql::Result<Vec<RunTraceSpanMetadata>> {
    struct RolledMetadata {
        key: String,
        scope: String,
        kind: String,
        values: serde_json::Map<String, serde_json::Value>,
        updated_at: DateTime<Utc>,
    }

    let mut fragments = all
        .iter()
        .filter(|candidate| {
            candidate.name == "metadata"
                && candidate.parent_span_id.as_deref() == Some(&parent.span_id)
        })
        .collect::<Vec<_>>();
    fragments.sort_by(|left, right| {
        left.start_time
            .cmp(&right.start_time)
            .then_with(|| left.span_id.cmp(&right.span_id))
    });

    let mut rolled: Vec<RolledMetadata> = Vec::new();
    for fragment in fragments {
        let Some(scope) = span_string_attribute(&fragment.attributes, "metadata.scope")? else {
            continue;
        };
        let Some(kind) = span_string_attribute(&fragment.attributes, "metadata.kind")? else {
            continue;
        };
        let Some(operation) = span_string_attribute(&fragment.attributes, "metadata.op")? else {
            continue;
        };
        let Some(raw_values) = span_attribute(&fragment.attributes, "metadata.values") else {
            continue;
        };
        let values = match raw_values {
            serde_json::Value::String(raw) => serde_json::from_str::<serde_json::Value>(raw).ok(),
            value if value.is_object() => Some(value.clone()),
            _ => None,
        };
        let Some(serde_json::Value::Object(values)) = values else {
            continue;
        };
        let Some(updated_at) =
            parse_db_time(&fragment.end_time).or_else(|| parse_db_time(&fragment.start_time))
        else {
            continue;
        };
        if !matches!(operation, "set" | "merge" | "delete" | "add") {
            continue;
        }
        let key = fragment
            .dynamic_span_id
            .as_deref()
            .filter(|value| !value.is_empty())
            .map(|dynamic_span_id| format!("dynamic:{dynamic_span_id}"))
            .unwrap_or_else(|| format!("span:{}", fragment.span_id));
        let index = if let Some(index) = rolled.iter().position(|metadata| metadata.key == key) {
            index
        } else {
            rolled.push(RolledMetadata {
                key: key.clone(),
                scope: scope.to_owned(),
                kind: kind.to_owned(),
                values: serde_json::Map::new(),
                updated_at,
            });
            rolled.len() - 1
        };
        let metadata = &mut rolled[index];
        if metadata.scope != scope || metadata.kind != kind {
            continue;
        }
        match operation {
            "set" => metadata.values = values,
            "merge" => metadata.values.extend(values),
            "delete" => {
                for key in values.keys() {
                    metadata.values.remove(key);
                }
            }
            "add" => {
                for (key, value) in values {
                    let Some(incoming) = value.as_f64() else {
                        continue;
                    };
                    let Some(current) = metadata.values.get(&key).and_then(|value| value.as_f64())
                    else {
                        metadata.values.insert(key, value);
                        continue;
                    };
                    if let Some(sum) = serde_json::Number::from_f64(current + incoming) {
                        metadata.values.insert(key, serde_json::Value::Number(sum));
                    }
                }
            }
            _ => unreachable!("metadata operations were validated above"),
        }
        metadata.updated_at = updated_at;
    }

    Ok(rolled
        .into_iter()
        .map(|metadata| RunTraceSpanMetadata {
            scope: GraphqlSpanMetadataScope(metadata.scope),
            kind: GraphqlSpanMetadataKind(metadata.kind),
            values: GraphqlSpanMetadataValues(serde_json::Value::Object(metadata.values)),
            updated_at: GraphqlTime(metadata.updated_at),
        })
        .collect())
}

fn is_wait_step_span(span: &StoredSpan) -> bool {
    matches!(
        span.attributes
            .get("step.op")
            .and_then(serde_json::Value::as_str),
        Some("WaitForEvent" | "WaitForSignal")
    )
}

fn step_retry_group_key(span: &StoredSpan) -> Option<String> {
    if !matches!(
        span.attributes
            .get("step.op")
            .and_then(serde_json::Value::as_str),
        Some("StepRun" | "StepError" | "StepFailed")
    ) {
        return None;
    }
    let group_id = span
        .attributes
        .get("sys.step.group.id")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())?;
    Some(group_id.to_owned())
}

fn should_group_step_retry_spans(spans: &[&StoredSpan]) -> bool {
    if spans.len() != 1 {
        return true;
    }
    let span = spans[0];
    let is_successful_step_run = matches!(
        span.attributes
            .get("step.op")
            .and_then(serde_json::Value::as_str),
        Some("StepRun" | "Step")
    ) && matches!(
        span.attributes
            .get("dynamic.status")
            .and_then(serde_json::Value::as_str)
            .or(span.status.as_deref()),
        Some("Completed")
    );
    !is_successful_step_run
}

fn build_root_child_spans(
    rows: &[&StoredSpan],
    all: &[StoredSpan],
    run_id: &str,
) -> async_graphql::Result<Vec<RunTraceSpan>> {
    let mut groups = HashMap::<String, Vec<&StoredSpan>>::new();
    for row in rows {
        if let Some(key) = step_retry_group_key(row) {
            groups.entry(key).or_default().push(row);
        }
    }
    let retry_groups = groups
        .into_iter()
        .filter(|(_, group)| should_group_step_retry_spans(group))
        .collect::<HashMap<_, _>>();
    let mut emitted = HashSet::new();
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(key) = step_retry_group_key(row) else {
            result.push(build_span(row, all, run_id)?);
            continue;
        };
        let Some(group) = retry_groups.get(&key) else {
            result.push(build_span(row, all, run_id)?);
            continue;
        };
        if emitted.insert(key.clone()) {
            result.push(build_step_retry_group(group, all, run_id, &key)?);
        }
    }
    Ok(result)
}

fn build_step_retry_group(
    rows: &[&StoredSpan],
    all: &[StoredSpan],
    run_id: &str,
    group_id: &str,
) -> async_graphql::Result<RunTraceSpan> {
    let mut ordered = rows.to_vec();
    ordered.sort_by(|left, right| {
        left.start_time
            .cmp(&right.start_time)
            .then_with(|| left.span_id.cmp(&right.span_id))
    });
    let mut children = ordered
        .iter()
        .map(|span| build_span(span, all, run_id))
        .collect::<async_graphql::Result<Vec<_>>>()?;
    let first = children
        .first()
        .ok_or_else(|| Error::new("step retry group has no attempts"))?;
    let last = children
        .last()
        .ok_or_else(|| Error::new("step retry group has no final attempt"))?;
    let first_queued_at = first.queued_at.clone();
    let scheduled_at = first.scheduled_at.clone();
    let started_at = first
        .started_at
        .clone()
        .unwrap_or_else(|| first_queued_at.clone());
    let queued_at = first_queued_at.clone();
    let retrying = ordered.last().is_some_and(|row| {
        row.attributes
            .get("step.op")
            .and_then(serde_json::Value::as_str)
            == Some("StepError")
    });
    let ended_at = if retrying {
        None
    } else {
        last.ended_at.clone()
    };
    let trace_id = last.trace_id.clone();
    let name = last.name.clone();
    let status = last.status;
    let output_id = if retrying {
        None
    } else {
        last.output_id.clone()
    };
    let step_op = last.step_op;
    let step_id = last.step_id.clone();
    let parent_span_id = last.parent_span_id.clone();
    let debug_run_id = last.debug_run_id.clone();
    let debug_session_id = last.debug_session_id.clone();
    let step_type = last.step_type.clone();
    let group_kind = last.group_kind.clone();
    let origin = last.origin.clone();
    let is_userland = last.is_userland;
    let userland_span = last.userland_span.clone();
    let metadata = last.metadata.clone();
    let response = last.response.clone();
    let skip_reason = last.skip_reason.clone();
    let skip_existing_run_id = last.skip_existing_run_id.clone();
    let duration = ended_at.as_ref().map(|end| {
        end.0
            .signed_duration_since(started_at.0)
            .num_milliseconds()
            .clamp(0, i64::from(i32::MAX)) as i32
    });
    let mut last_queue_time = first_queued_at;
    for (index, child) in children.iter_mut().enumerate() {
        child.name = format!("Attempt {index}");
        child.attempts = i32::try_from(index).ok();
        if index > 0 {
            child.queued_at = last_queue_time.clone();
        }
        if let Some(end) = &child.ended_at {
            last_queue_time = end.clone();
        }
    }
    if retrying {
        let last_attempt = children
            .last()
            .ok_or_else(|| Error::new("retrying step group has no failed attempt"))?;
        let last_attempt_trace_id = last_attempt.trace_id.clone();
        let last_attempt_end = last_attempt.ended_at.clone();
        let last_attempt_step_op = last_attempt.step_op;
        let last_attempt_step_id = last_attempt.step_id.clone();
        let last_attempt_span_id = last_attempt.span_id.clone();
        let next_attempt = i32::try_from(children.len()).ok();
        let next_queued_at = last_attempt_end.unwrap_or_else(|| GraphqlTime(Utc::now()));
        children.push(RunTraceSpan {
            run_id: GraphqlUlid(run_id.to_owned()),
            span_id: "queued".to_owned(),
            trace_id: last_attempt_trace_id,
            name: format!("Attempt {}", children.len()),
            status: RunTraceSpanStatus::Queued,
            attempts: next_attempt,
            duration: None,
            output_id: None,
            queued_at: next_queued_at,
            scheduled_at: None,
            started_at: None,
            ended_at: None,
            step_op: last_attempt_step_op,
            step_type: last_attempt_step_op
                .map(trace_step_op_name)
                .unwrap_or_default()
                .to_owned(),
            step_info: None,
            step_id: last_attempt_step_id,
            group_id: None,
            group_kind: None,
            origin: None,
            is_userland: false,
            userland_span: None,
            metadata: Vec::new(),
            response: None,
            skip_reason: None,
            skip_existing_run_id: None,
            parent_span_id: Some(last_attempt_span_id),
            debug_run_id: debug_run_id.clone(),
            debug_session_id: debug_session_id.clone(),
            is_root: false,
            children_spans: Vec::new(),
        });
    }
    let attempts = i32::try_from(ordered.len().saturating_sub(1)).ok();
    Ok(RunTraceSpan {
        run_id: GraphqlUlid(run_id.to_owned()),
        span_id: format!("steprun-{group_id}"),
        trace_id,
        name,
        status,
        attempts,
        duration,
        output_id,
        queued_at,
        scheduled_at,
        started_at: Some(started_at),
        ended_at,
        step_op,
        step_type: step_type.clone(),
        step_info: Some(TraceStepInfo::Run(RunStepInfo {
            step_type: Some(step_type.clone()),
        })),
        step_id,
        group_id: Some(group_id.to_owned()),
        group_kind,
        origin,
        is_userland,
        userland_span,
        metadata,
        response,
        skip_reason,
        skip_existing_run_id,
        parent_span_id,
        debug_run_id,
        debug_session_id,
        is_root: false,
        children_spans: children,
    })
}

/// Go consumes execution-scope spans while building a wait group. The direct
/// executor stores its wait and execution receipt as separate root children,
/// so omit the completed, output-free execution wrapper when a wait step is
/// present. Keep an active discovery visible until its response arrives.
fn is_completed_empty_direct_execution_group(span: &StoredSpan, all: &[StoredSpan]) -> bool {
    if span.name != "executor.step.discovery"
        || span
            .attributes
            .get("direct.execution.group")
            .and_then(serde_json::Value::as_bool)
            != Some(true)
    {
        return false;
    }
    let attempts = all
        .iter()
        .filter(|candidate| candidate.parent_span_id.as_deref() == Some(&span.span_id))
        .collect::<Vec<_>>();
    !attempts.is_empty()
        && attempts.iter().all(|attempt| {
            attempt.name == "executor.execution"
                && !attempt
                    .attributes
                    .get("is.function.output")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false)
                && matches!(
                    attempt
                        .attributes
                        .get("dynamic.status")
                        .and_then(serde_json::Value::as_str)
                        .or(attempt.status.as_deref()),
                    Some("Completed" | "Failed" | "Cancelled" | "Skipped" | "TimedOut")
                )
        })
}

fn span_attribute<'a>(
    attributes: &'a serde_json::Value,
    key: &str,
) -> Option<&'a serde_json::Value> {
    let legacy_key = format!("_inngest.{key}");
    attributes.get(key).or_else(|| attributes.get(&legacy_key))
}

fn span_string_attribute<'a>(
    attributes: &'a serde_json::Value,
    key: &str,
) -> async_graphql::Result<Option<&'a str>> {
    match span_attribute(attributes, key) {
        None => Ok(None),
        Some(serde_json::Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(Error::new(format!(
            "run span attribute {key} is not a string"
        ))),
    }
}

fn span_ulid_attribute(
    attributes: &serde_json::Value,
    key: &str,
) -> async_graphql::Result<Option<GraphqlUlid>> {
    span_string_attribute(attributes, key)?
        .map(|value| {
            Ulid::from_string(value)
                .map(|_| GraphqlUlid(value.to_owned()))
                .map_err(|error| {
                    Error::new(format!("run span attribute {key} is not a ULID: {error}"))
                })
        })
        .transpose()
}

fn span_time_attribute(
    attributes: &serde_json::Value,
    key: &str,
) -> async_graphql::Result<Option<DateTime<Utc>>> {
    let Some(value) = span_attribute(attributes, key) else {
        return Ok(None);
    };
    let milliseconds = match value {
        serde_json::Value::Number(value) => value.as_i64(),
        serde_json::Value::String(value) => value.parse::<i64>().ok(),
        _ => None,
    }
    .ok_or_else(|| {
        Error::new(format!(
            "run span attribute {key} is not a millisecond timestamp"
        ))
    })?;
    DateTime::<Utc>::from_timestamp_millis(milliseconds)
        .map(Some)
        .ok_or_else(|| Error::new(format!("run span attribute {key} is out of range")))
}

fn span_integer_attribute(
    attributes: &serde_json::Value,
    key: &str,
) -> async_graphql::Result<Option<i64>> {
    match span_attribute(attributes, key) {
        // Optional response facts are serialized as JSON null when an SDK
        // request fails before it returns an HTTP response. Keep that distinct
        // from malformed non-null values so a corrupt status still fails the
        // trace readback.
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(value)) => value
            .as_i64()
            .map(Some)
            .ok_or_else(|| Error::new(format!("run span attribute {key} is not an integer"))),
        Some(serde_json::Value::String(value)) => value
            .parse::<i64>()
            .map(Some)
            .map_err(|_| Error::new(format!("run span attribute {key} is not an integer"))),
        Some(_) => Err(Error::new(format!(
            "run span attribute {key} is not an integer"
        ))),
    }
}

fn trace_step_op_name(op: TraceStepOp) -> &'static str {
    match op {
        TraceStepOp::Invoke => "INVOKE",
        TraceStepOp::Run => "RUN",
        TraceStepOp::Sleep => "SLEEP",
        TraceStepOp::WaitForEvent => "WAIT_FOR_EVENT",
        TraceStepOp::AiGateway => "AI_GATEWAY",
        TraceStepOp::WaitForSignal => "WAIT_FOR_SIGNAL",
    }
}

fn span_bool_attribute(
    attributes: &serde_json::Value,
    key: &str,
) -> async_graphql::Result<Option<bool>> {
    let Some(value) = span_attribute(attributes, key) else {
        return Ok(None);
    };
    match value {
        serde_json::Value::Bool(value) => Ok(Some(*value)),
        serde_json::Value::String(value) => value
            .parse::<bool>()
            .map(Some)
            .map_err(|_| Error::new(format!("run span attribute {key} is not a boolean"))),
        _ => Err(Error::new(format!(
            "run span attribute {key} is not a boolean"
        ))),
    }
}

fn trace_run_status(status: i64) -> async_graphql::Result<FunctionRunStatus> {
    match status {
        100 => Ok(FunctionRunStatus::Queued),
        200 => Ok(FunctionRunStatus::Running),
        300 => Ok(FunctionRunStatus::Completed),
        400 => Ok(FunctionRunStatus::Failed),
        500 => Ok(FunctionRunStatus::Cancelled),
        600 => Ok(FunctionRunStatus::Skipped),
        other => Err(Error::new(format!("unsupported trace run status: {other}"))),
    }
}

fn trace_span_status(status: &str) -> async_graphql::Result<RunTraceSpanStatus> {
    match status.to_ascii_lowercase().as_str() {
        "failed" | "errored" => Ok(RunTraceSpanStatus::Failed),
        "scheduled" | "queued" => Ok(RunTraceSpanStatus::Queued),
        "running" | "invoking" => Ok(RunTraceSpanStatus::Running),
        "completed" | "timedout" => Ok(RunTraceSpanStatus::Completed),
        "sleeping" | "waiting" => Ok(RunTraceSpanStatus::Waiting),
        "cancelled" => Ok(RunTraceSpanStatus::Cancelled),
        "skipped" => Ok(RunTraceSpanStatus::Skipped),
        _ => Err(Error::new(format!(
            "unsupported trace span status: {status}"
        ))),
    }
}

fn time_from_ms(ms: i64) -> async_graphql::Result<DateTime<Utc>> {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .ok_or_else(|| Error::new(format!("timestamp is out of range: {ms}")))
}

fn parse_db_time(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(value) = DateTime::parse_from_rfc3339(value) {
        return Some(value.with_timezone(&Utc));
    }
    NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S"))
        .ok()
        .map(|value| value.and_utc())
}

#[Object]
impl Function {
    async fn id(&self) -> &str {
        &self.id
    }

    async fn name(&self) -> &str {
        &self.name
    }

    async fn slug(&self) -> &str {
        &self.slug
    }

    async fn config(&self) -> &str {
        &self.config
    }

    async fn concurrency(&self) -> async_graphql::Result<i32> {
        function_partition_concurrency(&self.config_value)
    }

    async fn triggers(&self) -> async_graphql::Result<Option<Vec<FunctionTrigger>>> {
        function_triggers(&self.config_value).map(Some)
    }

    async fn url(&self) -> async_graphql::Result<String> {
        self.config_value
            .get("steps")
            .and_then(serde_json::Value::as_array)
            .and_then(|steps| steps.first())
            .and_then(|step| step.get("uri"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| Error::new("function config has no first step URI"))
    }

    async fn configuration(&self) -> async_graphql::Result<FunctionConfiguration> {
        function_configuration(&self.config_value)
    }

    async fn failure_handler(&self, ctx: &Context<'_>) -> async_graphql::Result<Option<Function>> {
        load_function_by_slug(
            ctx.data::<SqlitePool>()?,
            &self.app_id,
            &format!("{}-failure", self.slug),
        )
        .await
    }

    #[graphql(name = "appID")]
    async fn app_id(&self) -> &str {
        &self.app_id
    }

    async fn app(&self, ctx: &Context<'_>) -> async_graphql::Result<App> {
        load_app(ctx.data::<SqlitePool>()?, &self.app_id)
            .await?
            .ok_or_else(|| Error::new("function app not found"))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
#[graphql(name = "FunctionTriggerTypes")]
enum FunctionTriggerType {
    #[graphql(name = "EVENT")]
    Event,
    #[graphql(name = "CRON")]
    Cron,
}

struct FunctionTrigger {
    kind: FunctionTriggerType,
    value: String,
    condition: Option<String>,
}

#[Object(name = "FunctionTrigger")]
impl FunctionTrigger {
    #[graphql(name = "type")]
    async fn trigger_type(&self) -> FunctionTriggerType {
        self.kind
    }

    async fn value(&self) -> &str {
        &self.value
    }

    async fn condition(&self) -> Option<&str> {
        self.condition.as_deref()
    }
}

struct FunctionConfiguration {
    cancellations: Vec<CancellationConfiguration>,
    retries: RetryConfiguration,
    priority: Option<String>,
    events_batch: Option<EventsBatchConfiguration>,
    concurrency: Vec<ConcurrencyConfiguration>,
    rate_limit: Option<RateLimitConfiguration>,
    debounce: Option<DebounceConfiguration>,
    throttle: Option<ThrottleConfiguration>,
    singleton: Option<SingletonConfiguration>,
}

#[Object(name = "FunctionConfiguration")]
impl FunctionConfiguration {
    async fn cancellations(&self) -> &[CancellationConfiguration] {
        &self.cancellations
    }

    async fn retries(&self) -> &RetryConfiguration {
        &self.retries
    }

    async fn priority(&self) -> Option<&str> {
        self.priority.as_deref()
    }

    #[graphql(name = "eventsBatch")]
    async fn events_batch(&self) -> Option<&EventsBatchConfiguration> {
        self.events_batch.as_ref()
    }

    async fn concurrency(&self) -> &[ConcurrencyConfiguration] {
        &self.concurrency
    }

    #[graphql(name = "rateLimit")]
    async fn rate_limit(&self) -> Option<&RateLimitConfiguration> {
        self.rate_limit.as_ref()
    }

    async fn debounce(&self) -> Option<&DebounceConfiguration> {
        self.debounce.as_ref()
    }

    async fn throttle(&self) -> Option<&ThrottleConfiguration> {
        self.throttle.as_ref()
    }

    async fn singleton(&self) -> Option<&SingletonConfiguration> {
        self.singleton.as_ref()
    }
}

struct CancellationConfiguration {
    event: String,
    timeout: Option<String>,
    condition: Option<String>,
}

#[Object(name = "CancellationConfiguration")]
impl CancellationConfiguration {
    async fn event(&self) -> &str {
        &self.event
    }

    async fn timeout(&self) -> Option<&str> {
        self.timeout.as_deref()
    }

    async fn condition(&self) -> Option<&str> {
        self.condition.as_deref()
    }
}

struct RetryConfiguration {
    value: i32,
    is_default: Option<bool>,
}

#[Object(name = "RetryConfiguration")]
impl RetryConfiguration {
    async fn value(&self) -> i32 {
        self.value
    }

    #[graphql(name = "isDefault")]
    async fn is_default(&self) -> Option<bool> {
        self.is_default
    }
}

struct EventsBatchConfiguration {
    max_size: i32,
    timeout: String,
    key: Option<String>,
}

#[Object(name = "EventsBatchConfiguration")]
impl EventsBatchConfiguration {
    #[graphql(name = "maxSize")]
    async fn max_size(&self) -> i32 {
        self.max_size
    }

    async fn timeout(&self) -> &str {
        &self.timeout
    }

    async fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum ConcurrencyScope {
    #[graphql(name = "ACCOUNT")]
    Account,
    #[graphql(name = "ENVIRONMENT")]
    Environment,
    #[graphql(name = "FUNCTION")]
    Function,
}

struct ConcurrencyConfiguration {
    scope: ConcurrencyScope,
    limit: ConcurrencyLimitConfiguration,
    key: Option<String>,
}

#[Object(name = "ConcurrencyConfiguration")]
impl ConcurrencyConfiguration {
    async fn scope(&self) -> ConcurrencyScope {
        self.scope
    }

    async fn limit(&self) -> &ConcurrencyLimitConfiguration {
        &self.limit
    }

    async fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

struct ConcurrencyLimitConfiguration {
    value: i32,
    is_plan_limit: Option<bool>,
}

#[Object(name = "ConcurrencyLimitConfiguration")]
impl ConcurrencyLimitConfiguration {
    async fn value(&self) -> i32 {
        self.value
    }

    #[graphql(name = "isPlanLimit")]
    async fn is_plan_limit(&self) -> Option<bool> {
        self.is_plan_limit
    }
}

struct RateLimitConfiguration {
    limit: i32,
    period: String,
    key: Option<String>,
}

#[Object(name = "RateLimitConfiguration")]
impl RateLimitConfiguration {
    async fn limit(&self) -> i32 {
        self.limit
    }

    async fn period(&self) -> &str {
        &self.period
    }

    async fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

struct DebounceConfiguration {
    period: String,
    key: Option<String>,
}

#[Object(name = "DebounceConfiguration")]
impl DebounceConfiguration {
    async fn period(&self) -> &str {
        &self.period
    }

    async fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

struct ThrottleConfiguration {
    burst: i32,
    key: Option<String>,
    limit: i32,
    period: String,
}

#[Object(name = "ThrottleConfiguration")]
impl ThrottleConfiguration {
    async fn burst(&self) -> i32 {
        self.burst
    }

    async fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }

    async fn limit(&self) -> i32 {
        self.limit
    }

    async fn period(&self) -> &str {
        &self.period
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
enum SingletonMode {
    #[graphql(name = "SKIP")]
    Skip,
    #[graphql(name = "CANCEL")]
    Cancel,
}

struct SingletonConfiguration {
    mode: SingletonMode,
    key: Option<String>,
}

#[Object(name = "SingletonConfiguration")]
impl SingletonConfiguration {
    async fn mode(&self) -> SingletonMode {
        self.mode
    }

    async fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

fn function_partition_concurrency(config: &serde_json::Value) -> async_graphql::Result<i32> {
    let Some(limits) = config
        .get("concurrency")
        .and_then(serde_json::Value::as_array)
    else {
        return Ok(0);
    };
    for limit in limits {
        let scope = limit
            .get("scope")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("fn");
        let key = limit.get("key").filter(|key| !key.is_null());
        if scope.eq_ignore_ascii_case("fn") && key.is_none() {
            return json_i32(limit.get("limit"), "function concurrency limit");
        }
    }
    Ok(0)
}

fn function_triggers(config: &serde_json::Value) -> async_graphql::Result<Vec<FunctionTrigger>> {
    let Some(triggers) = config.get("triggers").and_then(serde_json::Value::as_array) else {
        return Ok(Vec::new());
    };
    triggers
        .iter()
        .map(|trigger| {
            let trigger = trigger
                .as_object()
                .ok_or_else(|| Error::new("function trigger config is not an object"))?;
            let (kind, value) = if let Some(cron) =
                trigger.get("cron").and_then(serde_json::Value::as_str)
            {
                (FunctionTriggerType::Cron, cron)
            } else if let Some(event) = trigger.get("event").and_then(serde_json::Value::as_str) {
                (FunctionTriggerType::Event, event)
            } else {
                return Err(Error::new("function trigger config has no event or cron"));
            };
            let condition = trigger
                .get("if")
                .or_else(|| trigger.get("expression"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            Ok(FunctionTrigger {
                kind,
                value: value.to_owned(),
                condition,
            })
        })
        .collect()
}

fn function_configuration(
    config: &serde_json::Value,
) -> async_graphql::Result<FunctionConfiguration> {
    let first_step = config
        .get("steps")
        .and_then(serde_json::Value::as_array)
        .and_then(|steps| steps.first())
        .ok_or_else(|| Error::new("function config has no first step"))?;

    let retry_value = first_step
        .get("retries")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(4);
    let retry_value = i32::try_from(retry_value)
        .map_err(|_| Error::new("function retry count exceeds GraphQL Int range"))?;

    let cancellations = config
        .get("cancel")
        .and_then(serde_json::Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .map(|cancel| {
                    let event = cancel
                        .get("event")
                        .and_then(serde_json::Value::as_str)
                        .ok_or_else(|| Error::new("function cancellation has no event"))?;
                    Ok(CancellationConfiguration {
                        event: event.to_owned(),
                        timeout: optional_json_string(cancel, "timeout")?,
                        condition: optional_json_string(cancel, "if")?,
                    })
                })
                .collect::<async_graphql::Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();

    let concurrency = match config.get("concurrency") {
        Some(serde_json::Value::Array(limits)) => limits
            .iter()
            .map(|limit| {
                let scope = match limit
                    .get("scope")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("fn")
                    .to_ascii_lowercase()
                    .as_str()
                {
                    "account" => ConcurrencyScope::Account,
                    "env" => ConcurrencyScope::Environment,
                    "fn" => ConcurrencyScope::Function,
                    _ => return Err(Error::new("function concurrency scope is invalid")),
                };
                let value = json_i32(limit.get("limit"), "function concurrency limit")?;
                Ok(ConcurrencyConfiguration {
                    scope,
                    limit: ConcurrencyLimitConfiguration {
                        value,
                        is_plan_limit: Some(value == -1),
                    },
                    key: optional_json_string(limit, "key")?,
                })
            })
            .collect::<async_graphql::Result<Vec<_>>>()?,
        _ => vec![ConcurrencyConfiguration {
            scope: ConcurrencyScope::Account,
            limit: ConcurrencyLimitConfiguration {
                value: -1,
                is_plan_limit: Some(true),
            },
            key: None,
        }],
    };

    Ok(FunctionConfiguration {
        cancellations,
        retries: RetryConfiguration {
            value: retry_value,
            is_default: Some(retry_value == 4),
        },
        priority: config
            .get("priority")
            .and_then(|priority| priority.get("run"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        events_batch: config
            .get("batchEvents")
            .filter(|value| !value.is_null())
            .map(|batch| -> async_graphql::Result<_> {
                Ok(EventsBatchConfiguration {
                    max_size: json_i32(batch.get("maxSize"), "batch maxSize")?,
                    timeout: required_json_string(batch, "timeout", "batch timeout")?,
                    key: optional_json_string(batch, "key")?,
                })
            })
            .transpose()?,
        concurrency,
        rate_limit: config
            .get("rateLimit")
            .filter(|value| !value.is_null())
            .map(|limit| -> async_graphql::Result<_> {
                Ok(RateLimitConfiguration {
                    limit: json_i32(limit.get("limit"), "rate limit")?,
                    period: required_json_string(limit, "period", "rate limit period")?,
                    key: optional_json_string(limit, "key")?,
                })
            })
            .transpose()?,
        debounce: config
            .get("debounce")
            .filter(|value| !value.is_null())
            .map(|debounce| -> async_graphql::Result<_> {
                Ok(DebounceConfiguration {
                    period: required_json_string(debounce, "period", "debounce period")?,
                    key: optional_json_string(debounce, "key")?,
                })
            })
            .transpose()?,
        throttle: config
            .get("throttle")
            .filter(|value| !value.is_null())
            .map(|throttle| -> async_graphql::Result<_> {
                Ok(ThrottleConfiguration {
                    burst: json_i32(throttle.get("burst"), "throttle burst")?,
                    key: optional_json_string(throttle, "key")?,
                    limit: json_i32(throttle.get("limit"), "throttle limit")?,
                    period: required_json_string(throttle, "period", "throttle period")?,
                })
            })
            .transpose()?,
        singleton: config
            .get("singleton")
            .filter(|value| !value.is_null())
            .map(|singleton| -> async_graphql::Result<_> {
                let mode = match singleton
                    .get("mode")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("skip")
                    .to_ascii_lowercase()
                    .as_str()
                {
                    "skip" => SingletonMode::Skip,
                    "cancel" => SingletonMode::Cancel,
                    _ => return Err(Error::new("function singleton mode is invalid")),
                };
                Ok(SingletonConfiguration {
                    mode,
                    key: optional_json_string(singleton, "key")?,
                })
            })
            .transpose()?,
    })
}

fn json_i32(value: Option<&serde_json::Value>, field: &str) -> async_graphql::Result<i32> {
    value
        .and_then(serde_json::Value::as_i64)
        .and_then(|value| i32::try_from(value).ok())
        .ok_or_else(|| Error::new(format!("{field} is not a GraphQL Int")))
}

fn required_json_string(
    value: &serde_json::Value,
    key: &str,
    field: &str,
) -> async_graphql::Result<String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| Error::new(format!("{field} is missing")))
}

fn optional_json_string(
    value: &serde_json::Value,
    key: &str,
) -> async_graphql::Result<Option<String>> {
    match value.get(key) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(Error::new(format!(
            "function config field {key} is not a string"
        ))),
    }
}

fn app_from_row(row: SqliteRow) -> async_graphql::Result<App> {
    Ok(App {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        sdk_language: row.try_get("sdk_language")?,
        sdk_version: row.try_get("sdk_version")?,
        framework: row.try_get("framework")?,
        url: row.try_get("url")?,
        checksum: row.try_get("checksum")?,
        error: row.try_get("error")?,
        method: row.try_get("method")?,
        app_version: row.try_get("app_version")?,
        metadata: row.try_get("metadata")?,
    })
}

fn function_from_row(row: SqliteRow) -> async_graphql::Result<Function> {
    let config: String = row.try_get("config")?;
    let config_value = serde_json::from_str(&config)
        .map_err(|error| Error::new(format!("invalid stored function config: {error}")))?;
    Ok(Function {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        slug: row.try_get("slug")?,
        app_id: row.try_get("app_id")?,
        config,
        config_value,
    })
}

async fn load_app(db: &SqlitePool, id: &str) -> async_graphql::Result<Option<App>> {
    sqlx::query(
        "SELECT id, name, sdk_language, sdk_version, framework, url, checksum, error, method, app_version, metadata
         FROM apps WHERE id = ? LIMIT 1",
    )
        .bind(id)
        .fetch_optional(db)
        .await?
        .map(app_from_row)
        .transpose()
}

async fn load_function_by_id(db: &SqlitePool, id: &str) -> async_graphql::Result<Option<Function>> {
    sqlx::query("SELECT id, name, slug, app_id, config FROM functions WHERE id = ? LIMIT 1")
        .bind(id)
        .fetch_optional(db)
        .await?
        .map(function_from_row)
        .transpose()
}

async fn load_function_by_slug(
    db: &SqlitePool,
    app_id: &str,
    slug: &str,
) -> async_graphql::Result<Option<Function>> {
    sqlx::query(
        "SELECT id, name, slug, app_id, config
         FROM functions WHERE app_id = ? AND slug = ? AND archived_at IS NULL LIMIT 1",
    )
    .bind(app_id)
    .bind(slug)
    .fetch_optional(db)
    .await?
    .map(function_from_row)
    .transpose()
}

async fn load_function_by_slug_any(
    db: &SqlitePool,
    slug: &str,
) -> async_graphql::Result<Option<Function>> {
    sqlx::query(
        "SELECT id, name, slug, app_id, config
         FROM functions WHERE slug = ? AND archived_at IS NULL ORDER BY id LIMIT 1",
    )
    .bind(slug)
    .fetch_optional(db)
    .await?
    .map(function_from_row)
    .transpose()
}

async fn load_run_defers(db: &SqlitePool, run_id: &str) -> async_graphql::Result<Vec<RunDefer>> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT attributes FROM spans
         WHERE run_id = ? AND name = 'executor.defer' ORDER BY span_id",
    )
    .bind(run_id)
    .fetch_all(db)
    .await?;
    let mut defers = Vec::new();
    for raw in rows {
        let attributes: serde_json::Value = serde_json::from_str(&raw)
            .map_err(|error| Error::new(format!("invalid defer span attributes: {error}")))?;
        let Some(hashed_defer_id) = span_string_attribute(&attributes, "defer.hashed_id")? else {
            continue;
        };
        let Some(status) = span_string_attribute(&attributes, "defer.status")? else {
            continue;
        };
        let status = match status.to_ascii_lowercase().as_str() {
            "after_run" | "scheduled" => RunDeferStatus::Scheduled,
            "aborted" => RunDeferStatus::Aborted,
            "rejected" => RunDeferStatus::Rejected,
            _ => continue,
        };
        let userland_defer_id = span_string_attribute(&attributes, "defer.userland_id")?
            .unwrap_or_default()
            .to_owned();
        let fn_slug = span_string_attribute(&attributes, "defer.fn_slug")?
            .unwrap_or_default()
            .to_owned();
        let run_id = span_ulid_attribute(&attributes, "defer.child_run_id")?;
        defers.push(RunDefer {
            hashed_defer_id: hashed_defer_id.to_owned(),
            userland_defer_id,
            fn_slug,
            status,
            run_id,
        });
    }
    defers.sort_by(|left, right| left.hashed_defer_id.cmp(&right.hashed_defer_id));
    Ok(defers)
}

async fn load_run_deferred_from(
    db: &SqlitePool,
    run_id: &str,
) -> async_graphql::Result<Vec<RunDeferredFrom>> {
    let rows: Vec<(Option<String>, String)> = sqlx::query_as(
        "SELECT parent_span_id, attributes FROM spans
         WHERE run_id = ? AND name = 'executor.run' ORDER BY start_time, span_id",
    )
    .bind(run_id)
    .fetch_all(db)
    .await?;
    for (parent_span_id, raw) in rows {
        if parent_span_id.is_some() {
            continue;
        }
        let attributes: serde_json::Value = serde_json::from_str(&raw)
            .map_err(|error| Error::new(format!("invalid run span attributes: {error}")))?;
        let Some(fn_slug) = span_string_attribute(&attributes, "defer.parent_fn_slug")? else {
            continue;
        };
        let Some(raw_parent_ids) = span_attribute(&attributes, "defer.parent_run_ids") else {
            continue;
        };
        let parent_ids = raw_parent_ids
            .as_array()
            .ok_or_else(|| Error::new("run span defer.parent_run_ids is not an array"))?;
        let parents = parent_ids
            .iter()
            .filter_map(serde_json::Value::as_str)
            .filter_map(|value| Ulid::from_string(value).ok())
            .map(|run_id| RunDeferredFrom {
                run_id: GraphqlUlid(run_id.to_string()),
                fn_slug: fn_slug.to_owned(),
            })
            .collect();
        return Ok(parents);
    }
    Ok(Vec::new())
}

async fn load_functions(
    db: &SqlitePool,
    app_id: Option<&str>,
) -> async_graphql::Result<Vec<Function>> {
    let rows = match app_id {
        Some(app_id) => {
            sqlx::query(
                "SELECT f.id, f.name, f.slug, f.app_id, f.config
                 FROM functions f
                 WHERE f.app_id = ? AND f.archived_at IS NULL
                 ORDER BY f.slug, f.id",
            )
            .bind(app_id)
            .fetch_all(db)
            .await?
        }
        None => {
            sqlx::query(
                "SELECT f.id, f.name, f.slug, f.app_id, f.config
                 FROM functions f JOIN apps a ON a.id = f.app_id
                 WHERE f.archived_at IS NULL AND a.archived_at IS NULL
                 ORDER BY f.slug, f.id",
            )
            .fetch_all(db)
            .await?
        }
    };
    rows.into_iter().map(function_from_row).collect()
}

#[cfg(test)]
mod tests {
    use super::{
        FunctionRunStatus, GraphSchema, GraphqlTime, GraphqlUuid, MAX_QUERY_COMPLEXITY,
        MAX_QUERY_DEPTH, Request, SqlitePool, StoredSpan, TraceStepOp, WorkerConnectionPageCursor,
        WorkerConnectionStatus, WorkerConnectionsFilter, WorkerConnectionsOrderBy,
        WorkerConnectionsOrderByDirection, WorkerConnectionsOrderByField, build_span,
        function_run_status, paginate_worker_connections, schema, schema_with_limits,
        span_integer_attribute, span_string_attribute, span_time_attribute,
    };
    use crate::connect_api::WorkerConnectionSnapshot;
    use base64::Engine as _;
    use chrono::{DateTime, Utc};
    use sqlx::sqlite::SqlitePoolOptions;
    use std::collections::{BTreeMap, HashMap, HashSet};
    use uuid::Uuid;

    const GO_QUERY_SDL: &str = include_str!("../../../../pkg/coreapi/gql.query.graphql");
    const GO_MUTATIONS_SDL: &str = include_str!("../../../../pkg/coreapi/gql.mutations.graphql");
    const GO_SCHEMA_SDL: &str = include_str!("../../../../pkg/coreapi/gql.schema.graphql");
    const DEV_UI_COREAPI: &str = include_str!("../../../../ui/apps/dev-server-ui/src/coreapi.ts");

    #[tokio::test]
    async fn dev_ui_coreapi_documents_validate_against_the_rust_schema() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy("sqlite::memory:")
            .unwrap();
        // Check the actual UI documents against the production query budget,
        // including the nested trace tree used by GetRun.
        let schema = schema(db);
        let docs = dev_ui_graphql_documents(DEV_UI_COREAPI);
        let document_names: HashSet<_> = docs.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            document_names,
            HashSet::from([
                "GetEvent",
                "GetFunctions",
                "GetFunction",
                "GetApps",
                "GetApp",
                "CreateApp",
                "UpdateApp",
                "DeleteApp",
                "InvokeFunction",
                "CancelRun",
                "Rerun",
                "RerunFromStep",
                "GetRuns",
                "CountRuns",
                "GetRun",
                "GetRunLinkage",
                "GetRunTrace",
                "GetTraceResult",
                "GetTrigger",
                "GetWorkerConnections",
                "CountWorkerConnections",
                "GetEventsV2",
                "GetEventV2",
                "GetEventV2Payload",
                "GetEventV2Runs",
            ]),
            "dev UI GraphQL operation inventory changed; update the validator list"
        );

        for (operation_name, document) in docs {
            let response = schema
                .execute(
                    async_graphql::Request::new(document).operation_name(operation_name.clone()),
                )
                .await;
            let schema_errors: Vec<_> = response
                .errors
                .iter()
                .filter(|error| {
                    error.path.is_empty()
                        && !(error.message.starts_with("Variable \"")
                            && error.message.contains("was not provided"))
                })
                .map(|error| error.message.as_str())
                .collect();
            assert!(
                schema_errors.is_empty(),
                "dev UI operation {operation_name} is rejected by the Rust schema: {schema_errors:?}"
            );
        }
    }

    #[tokio::test]
    async fn dev_ui_get_run_fits_the_bounded_production_query_budget() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let get_run = dev_ui_graphql_documents(DEV_UI_COREAPI)
            .into_iter()
            .find_map(|(name, document)| (name == "GetRun").then_some(document))
            .expect("dev UI GetRun operation");
        let request = || {
            Request::new(get_run.clone())
                .operation_name("GetRun")
                .variables(async_graphql::Variables::from_json(serde_json::json!({
                    "runID": "01JGFJJZ00R8C27W3Y4A1AS5RD"
                })))
        };

        let production_response = schema(db.clone()).execute(request()).await;
        assert!(
            production_response.errors.iter().all(|error| {
                error.message != "Query is too complex."
                    && error.message != "Query is nested too deep."
            }),
            "the exact dev UI GetRun document must pass the production query budget: {:?}",
            production_response.errors
        );

        async fn has_limit_error(
            db: &SqlitePool,
            query: &str,
            depth: usize,
            complexity: usize,
            expected: &str,
        ) -> bool {
            let response = schema_with_limits(db.clone(), depth, complexity)
                .execute(
                    Request::new(query.to_owned())
                        .operation_name("GetRun")
                        .variables(async_graphql::Variables::from_json(serde_json::json!({
                            "runID": "01JGFJJZ00R8C27W3Y4A1AS5RD"
                        }))),
                )
                .await;
            response
                .errors
                .iter()
                .any(|error| error.message == expected)
        }

        async fn first_passing_limit(
            db: &SqlitePool,
            query: &str,
            mut low: usize,
            mut high: usize,
            depth: bool,
        ) -> usize {
            let expected = if depth {
                "Query is nested too deep."
            } else {
                "Query is too complex."
            };
            while low < high {
                let middle = low + (high - low) / 2;
                let (max_depth, max_complexity) = if depth {
                    (middle, usize::MAX)
                } else {
                    (usize::MAX, middle)
                };
                if has_limit_error(db, query, max_depth, max_complexity, expected).await {
                    low = middle + 1;
                } else {
                    high = middle;
                }
            }
            low
        }

        let measured_depth = first_passing_limit(&db, &get_run, 1, 64, true).await;
        let measured_complexity = first_passing_limit(&db, &get_run, 1, 4096, false).await;
        eprintln!(
            "dev UI GetRun measured GraphQL depth={measured_depth}, complexity={measured_complexity}; production caps are {MAX_QUERY_DEPTH}/{MAX_QUERY_COMPLEXITY}"
        );
        assert!(measured_depth <= MAX_QUERY_DEPTH);
        assert!(measured_complexity <= MAX_QUERY_COMPLEXITY);
    }

    fn dev_ui_graphql_documents(source: &str) -> Vec<(String, String)> {
        let mut blocks = Vec::new();
        let mut remaining = source;
        while let Some(start) = remaining.find("gql`") {
            let template = &remaining[start + "gql`".len()..];
            let Some(end) = template.find('`') else {
                break;
            };
            blocks.push(template[..end].to_owned());
            remaining = &template[end + 1..];
        }

        let fragments: HashMap<String, String> = blocks
            .iter()
            .filter_map(|block| {
                let name = graphql_definition_name(block, "fragment")?;
                Some((name, block.clone()))
            })
            .collect();
        blocks
            .iter()
            .filter_map(|block| {
                let name = graphql_definition_name(block, "query")
                    .or_else(|| graphql_definition_name(block, "mutation"))?;
                let mut document = block.clone();
                let mut pending = graphql_fragment_refs(block);
                let mut added = HashSet::new();
                while let Some(fragment) = pending.pop() {
                    if !added.insert(fragment.clone()) {
                        continue;
                    }
                    if let Some(definition) = fragments.get(&fragment) {
                        pending.extend(graphql_fragment_refs(definition));
                        document.push('\n');
                        document.push_str(definition);
                    }
                }
                Some((name, document))
            })
            .collect()
    }

    fn graphql_definition_name(block: &str, keyword: &str) -> Option<String> {
        let rest = block.split_once(keyword)?.1.trim_start();
        let name = rest
            .chars()
            .take_while(|character| character.is_ascii_alphanumeric() || *character == '_')
            .collect::<String>();
        (!name.is_empty()).then_some(name)
    }

    fn graphql_fragment_refs(block: &str) -> Vec<String> {
        let mut refs = Vec::new();
        let mut remaining = block;
        while let Some(start) = remaining.find("...") {
            remaining = &remaining[start + 3..];
            let name = remaining
                .chars()
                .take_while(|character| character.is_ascii_alphanumeric() || *character == '_')
                .collect::<String>();
            let consumed = name.len().min(remaining.len());
            if !name.is_empty() && name != "on" {
                refs.push(name);
            }
            remaining = &remaining[consumed..];
        }
        refs
    }

    #[test]
    fn direct_execution_attempts_group_as_finalization_in_attempt_order() {
        let run_id = ulid::Ulid::new().to_string();
        let make_span = |span_id: &str,
                         parent_span_id: Option<&str>,
                         name: &str,
                         start_ms: i64,
                         end_ms: i64,
                         attributes: serde_json::Value,
                         status: &str| StoredSpan {
            span_id: span_id.to_owned(),
            trace_id: "trace-id".to_owned(),
            dynamic_span_id: None,
            parent_span_id: parent_span_id.map(str::to_owned),
            name: name.to_owned(),
            start_time: crate::run_trace::sqlite_timestamp(start_ms),
            end_time: crate::run_trace::sqlite_timestamp(end_ms),
            attributes,
            status: Some(status.to_owned()),
        };
        let parent = make_span(
            "discovery",
            Some("root"),
            "executor.step.discovery",
            1_000,
            1_000,
            serde_json::json!({
                "dynamic.status": "Queued",
                "queued_at": 1_000,
                "direct.execution.group": true
            }),
            "Queued",
        );
        let second = make_span(
            "execution-1",
            Some("discovery"),
            "executor.execution",
            3_000,
            4_000,
            serde_json::json!({
                "dynamic.status": "Completed",
                "step.attempt": 1,
                "is.function.output": true,
                "output.id": "output-1"
            }),
            "Completed",
        );
        let first = make_span(
            "execution-0",
            Some("discovery"),
            "executor.execution",
            2_000,
            2_500,
            serde_json::json!({
                "dynamic.status": "Completed",
                "step.attempt": 0
            }),
            "Completed",
        );
        let spans = vec![parent.clone(), second, first];

        let group = build_span(&parent, &spans, &run_id).unwrap();
        assert_eq!(group.name, "Finalization");
        assert!(matches!(group.status, super::RunTraceSpanStatus::Completed));
        assert_eq!(group.attempts, Some(1));
        assert_eq!(group.output_id, None);
        assert_eq!(group.started_at.unwrap().0.timestamp_millis(), 2_000);
        assert_eq!(group.ended_at.unwrap().0.timestamp_millis(), 4_000);
        assert_eq!(group.children_spans.len(), 2);
        assert_eq!(group.children_spans[0].name, "Attempt 0");
        assert!(matches!(
            group.children_spans[0].status,
            super::RunTraceSpanStatus::Completed
        ));
        assert_eq!(group.children_spans[0].output_id, None);
        assert_eq!(
            group.children_spans[0].queued_at.0.timestamp_millis(),
            1_000
        );
        assert_eq!(group.children_spans[1].name, "Attempt 1");
        assert!(matches!(
            group.children_spans[1].status,
            super::RunTraceSpanStatus::Completed
        ));
        assert_eq!(
            group.children_spans[1].output_id.as_deref(),
            Some("output-1")
        );
        assert_eq!(
            group.children_spans[1].queued_at.0.timestamp_millis(),
            2_500
        );

        let discovery = make_span(
            "discovery-no-output",
            Some("root"),
            "executor.step.discovery",
            5_000,
            5_000,
            serde_json::json!({
                "dynamic.status": "Queued",
                "queued_at": 5_000,
                "direct.execution.group": true
            }),
            "Queued",
        );
        let discovery_attempt = make_span(
            "execution-no-output",
            Some("discovery-no-output"),
            "executor.execution",
            5_000,
            5_250,
            serde_json::json!({
                "dynamic.status": "Completed",
                "step.attempt": 0
            }),
            "Completed",
        );
        let discovery_spans = vec![discovery.clone(), discovery_attempt];
        let discovery_group = build_span(&discovery, &discovery_spans, &run_id).unwrap();
        assert_eq!(discovery_group.name, "executor.execution");
        assert_eq!(discovery_group.children_spans.len(), 1);
        assert_eq!(discovery_group.children_spans[0].name, "Attempt 0");
        assert_eq!(discovery_group.children_spans[0].output_id, None);
    }

    #[test]
    fn response_status_null_is_absent_for_failed_attempts_and_invalid_types_fail() {
        let run_id = ulid::Ulid::new().to_string();
        for status in ["Errored", "Failed"] {
            let span = StoredSpan {
                span_id: format!("execution-{status}"),
                trace_id: "trace-id".to_owned(),
                dynamic_span_id: None,
                parent_span_id: Some("discovery".to_owned()),
                name: "executor.execution".to_owned(),
                start_time: crate::run_trace::sqlite_timestamp(1_800_000_000_000),
                end_time: crate::run_trace::sqlite_timestamp(1_800_000_000_100),
                attributes: serde_json::json!({
                    "dynamic.status": status,
                    "response.status_code": null
                }),
                status: Some(status.to_owned()),
            };
            let rendered = build_span(&span, std::slice::from_ref(&span), &run_id).unwrap();
            assert!(rendered.response.is_none(), "status {status}");
        }

        let malformed = serde_json::json!({"response.status_code": true});
        assert!(span_integer_attribute(&malformed, "response.status_code").is_err());
        let null_required = serde_json::json!({"run.id": null, "started_at": null});
        assert!(span_string_attribute(&null_required, "run.id").is_err());
        assert!(span_time_attribute(&null_required, "started_at").is_err());
    }

    #[test]
    fn step_groups_follow_go_group_ids_and_preserve_distinct_step_ids() {
        let run_id = ulid::Ulid::new().to_string();
        let root = StoredSpan {
            span_id: "root".into(),
            trace_id: "trace-id".into(),
            dynamic_span_id: None,
            parent_span_id: None,
            name: "executor.run".into(),
            start_time: crate::run_trace::sqlite_timestamp(1_000),
            end_time: crate::run_trace::sqlite_timestamp(9_000),
            attributes: serde_json::json!({"dynamic.status":"Completed"}),
            status: Some("Completed".into()),
        };
        let make_step = |span_id: &str,
                         step_id: &str,
                         group_id: &str,
                         op: &str,
                         attempt: i64,
                         status: &str,
                         start_ms: i64,
                         end_ms: i64,
                         output_id: Option<&str>| {
            let mut attributes = serde_json::json!({
                "dynamic.status": status,
                "step.id": step_id,
                "step.name": "same display name",
                "step.op": op,
                "step.attempt": attempt,
                "sys.step.group.id": group_id
            });
            if let Some(output_id) = output_id {
                attributes["output.id"] = serde_json::Value::String(output_id.into());
            }
            StoredSpan {
                span_id: span_id.into(),
                trace_id: "trace-id".into(),
                dynamic_span_id: None,
                parent_span_id: Some("root".into()),
                name: "executor.step".into(),
                start_time: crate::run_trace::sqlite_timestamp(start_ms),
                end_time: crate::run_trace::sqlite_timestamp(end_ms),
                attributes,
                status: Some(status.into()),
            }
        };
        let first = make_step(
            "step-a-error-0",
            "step-a",
            "group-a",
            "StepError",
            0,
            "Errored",
            2_000,
            2_100,
            Some("step-a-error-output"),
        );
        let second = make_step(
            "step-a-complete",
            "step-a",
            "group-a",
            "StepRun",
            2,
            "Completed",
            2_400,
            2_500,
            Some("step-a-final-output"),
        );
        let middle = make_step(
            "step-a-error-1",
            "step-a",
            "group-a",
            "StepError",
            1,
            "Errored",
            2_200,
            2_300,
            Some("step-a-error-output-1"),
        );
        let other_first = make_step(
            "step-b-error-0",
            "step-b",
            "group-b",
            "StepError",
            0,
            "Errored",
            3_000,
            3_100,
            Some("step-b-error-output"),
        );
        let other_final = make_step(
            "step-b-complete",
            "step-b",
            "group-b",
            "StepRun",
            1,
            "Completed",
            3_200,
            3_300,
            Some("step-b-final-output"),
        );
        let shared_first = make_step(
            "shared-step-c",
            "step-c",
            "group-shared",
            "StepRun",
            0,
            "Completed",
            5_000,
            5_100,
            Some("shared-output-c"),
        );
        let shared_last = make_step(
            "shared-step-d",
            "step-d",
            "group-shared",
            "StepRun",
            0,
            "Completed",
            5_200,
            5_300,
            Some("shared-output-d"),
        );
        let empty_error = make_step(
            "empty-step-error",
            "",
            "group-empty-step-id",
            "StepError",
            0,
            "Errored",
            6_000,
            6_100,
            Some("empty-step-error-output"),
        );
        let empty_final = make_step(
            "empty-step-complete",
            "",
            "group-empty-step-id",
            "StepRun",
            1,
            "Completed",
            6_200,
            6_300,
            Some("empty-step-final-output"),
        );
        let no_retry = make_step(
            "step-single",
            "step-single",
            "group-single",
            "StepRun",
            0,
            "Completed",
            4_000,
            4_100,
            Some("step-single-output"),
        );
        let terminal_failure = make_step(
            "step-terminal-failure",
            "step-terminal-failure",
            "group-terminal-failure",
            "StepFailed",
            0,
            "Failed",
            7_000,
            7_100,
            Some("step-terminal-failure-output"),
        );
        let mut retrying_failure = make_step(
            "step-retrying-failure",
            "step-retrying-failure",
            "group-retrying-failure",
            "StepError",
            0,
            "Errored",
            8_000,
            8_100,
            Some("step-retrying-failure-output"),
        );
        retrying_failure.attributes["debug.run.id"] = "01HF7YAT000000000000000008".into();
        retrying_failure.attributes["debug.session.id"] = "01HF7YAT000000000000000009".into();
        let spans = vec![
            root.clone(),
            first,
            middle,
            second,
            other_first,
            other_final,
            shared_first,
            shared_last,
            empty_error,
            empty_final,
            no_retry,
            terminal_failure,
            retrying_failure,
        ];

        let run = build_span(&root, &spans, &run_id).unwrap();
        assert_eq!(run.children_spans.len(), 7);
        let first_group = &run.children_spans[0];
        assert_eq!(first_group.span_id, "steprun-group-a");
        assert_eq!(first_group.name, "same display name");
        assert_eq!(first_group.step_id.as_deref(), Some("step-a"));
        assert_eq!(first_group.attempts, Some(2));
        assert_eq!(
            first_group.output_id.as_deref(),
            Some("step-a-final-output")
        );
        assert!(matches!(
            first_group.status,
            super::RunTraceSpanStatus::Completed
        ));
        assert_eq!(first_group.children_spans.len(), 3);
        assert_eq!(first_group.children_spans[0].name, "Attempt 0");
        assert!(matches!(
            first_group.children_spans[0].status,
            super::RunTraceSpanStatus::Failed
        ));
        assert_eq!(first_group.children_spans[1].name, "Attempt 1");
        assert!(matches!(
            first_group.children_spans[1].status,
            super::RunTraceSpanStatus::Failed
        ));
        assert_eq!(first_group.children_spans[2].name, "Attempt 2");
        assert!(matches!(
            first_group.children_spans[2].status,
            super::RunTraceSpanStatus::Completed
        ));

        let second_group = &run.children_spans[1];
        assert_eq!(second_group.span_id, "steprun-group-b");
        assert_eq!(second_group.step_id.as_deref(), Some("step-b"));
        assert_eq!(second_group.children_spans.len(), 2);
        assert_eq!(
            second_group.output_id.as_deref(),
            Some("step-b-final-output")
        );

        let shared_group = &run.children_spans[2];
        assert_eq!(shared_group.span_id, "steprun-group-shared");
        assert_eq!(shared_group.children_spans.len(), 2);
        assert_eq!(
            shared_group.children_spans[0].step_id.as_deref(),
            Some("step-c")
        );
        assert_eq!(
            shared_group.children_spans[1].step_id.as_deref(),
            Some("step-d")
        );

        let empty_group = &run.children_spans[3];
        assert_eq!(empty_group.span_id, "steprun-group-empty-step-id");
        assert_eq!(empty_group.step_id.as_deref(), Some(""));
        assert_eq!(empty_group.children_spans.len(), 2);
        assert!(
            empty_group
                .children_spans
                .iter()
                .all(|child| child.step_id.as_deref() == Some(""))
        );

        let single = &run.children_spans[4];
        assert_eq!(single.span_id, "step-single");
        assert_eq!(single.children_spans.len(), 0);
        assert_eq!(single.output_id.as_deref(), Some("step-single-output"));

        let terminal_failure = &run.children_spans[5];
        assert_eq!(terminal_failure.span_id, "steprun-group-terminal-failure");
        assert!(matches!(
            terminal_failure.status,
            super::RunTraceSpanStatus::Failed
        ));
        assert_eq!(terminal_failure.attempts, Some(0));
        assert_eq!(terminal_failure.children_spans.len(), 1);
        assert_eq!(terminal_failure.children_spans[0].name, "Attempt 0");
        assert_eq!(
            terminal_failure.output_id.as_deref(),
            Some("step-terminal-failure-output")
        );

        let retrying_failure = &run.children_spans[6];
        assert_eq!(retrying_failure.span_id, "steprun-group-retrying-failure");
        assert!(matches!(
            retrying_failure.status,
            super::RunTraceSpanStatus::Failed
        ));
        assert_eq!(retrying_failure.attempts, Some(0));
        assert_eq!(retrying_failure.output_id, None);
        assert!(retrying_failure.ended_at.is_none());
        assert_eq!(
            retrying_failure
                .debug_run_id
                .as_ref()
                .map(|id| id.0.as_str()),
            Some("01HF7YAT000000000000000008")
        );
        assert_eq!(
            retrying_failure
                .debug_session_id
                .as_ref()
                .map(|id| id.0.as_str()),
            Some("01HF7YAT000000000000000009")
        );
        assert_eq!(retrying_failure.children_spans.len(), 2);
        assert_eq!(retrying_failure.children_spans[0].name, "Attempt 0");
        assert!(matches!(
            retrying_failure.children_spans[0].status,
            super::RunTraceSpanStatus::Failed
        ));
        let queued_attempt = &retrying_failure.children_spans[1];
        assert_eq!(queued_attempt.span_id, "queued");
        assert_eq!(queued_attempt.name, "Attempt 1");
        assert_eq!(queued_attempt.attempts, Some(1));
        assert_eq!(
            queued_attempt.debug_run_id.as_ref().map(|id| id.0.as_str()),
            Some("01HF7YAT000000000000000008")
        );
        assert_eq!(
            queued_attempt
                .debug_session_id
                .as_ref()
                .map(|id| id.0.as_str()),
            Some("01HF7YAT000000000000000009")
        );
        assert!(matches!(
            queued_attempt.status,
            super::RunTraceSpanStatus::Queued
        ));
        assert_eq!(
            queued_attempt.parent_span_id.as_deref(),
            Some("step-retrying-failure")
        );
        assert_eq!(queued_attempt.queued_at.0.timestamp_millis(), 8_100);
    }

    #[test]
    fn completed_empty_discovery_is_hidden_beside_wait_but_active_one_remains() {
        let run_id = ulid::Ulid::new().to_string();
        let make_span = |span_id: &str,
                         parent_span_id: Option<&str>,
                         name: &str,
                         start_ms: i64,
                         end_ms: i64,
                         attributes: serde_json::Value,
                         status: &str| StoredSpan {
            span_id: span_id.to_owned(),
            trace_id: "trace-id".to_owned(),
            dynamic_span_id: None,
            parent_span_id: parent_span_id.map(str::to_owned),
            name: name.to_owned(),
            start_time: crate::run_trace::sqlite_timestamp(start_ms),
            end_time: crate::run_trace::sqlite_timestamp(end_ms),
            attributes,
            status: Some(status.to_owned()),
        };
        let root = make_span(
            "root",
            None,
            "executor.run",
            1_000,
            5_000,
            serde_json::json!({"dynamic.status":"Running"}),
            "Running",
        );
        let discovery = make_span(
            "discovery",
            Some("root"),
            "executor.step.discovery",
            1_500,
            1_500,
            serde_json::json!({
                "dynamic.status":"Queued",
                "direct.execution.group":true,
                "group.id":"wait-group"
            }),
            "Queued",
        );
        let completed_attempt = make_span(
            "execution-completed",
            Some("discovery"),
            "executor.execution",
            1_600,
            1_700,
            serde_json::json!({
                "dynamic.status":"Completed",
                "step.attempt":0
            }),
            "Completed",
        );
        let waiting = make_span(
            "wait-step",
            Some("root"),
            "executor.step",
            1_800,
            1_800,
            serde_json::json!({
                "dynamic.status":"Waiting",
                "step.id":"wait-step",
                "step.name":"dummy",
                "step.op":"WaitForEvent",
                "step.event_name":"resume",
                "step.timeout_ms":1_900
            }),
            "Queued",
        );

        let completed_spans = vec![
            root.clone(),
            discovery.clone(),
            completed_attempt.clone(),
            waiting.clone(),
        ];
        let run = build_span(&root, &completed_spans, &run_id).unwrap();
        assert_eq!(run.children_spans.len(), 1);
        assert_eq!(run.children_spans[0].name, "dummy");
        assert!(matches!(
            run.children_spans[0].step_op,
            Some(TraceStepOp::WaitForEvent)
        ));
        assert!(matches!(
            run.children_spans[0].status,
            super::RunTraceSpanStatus::Waiting
        ));

        let run = build_span(
            &root,
            &[root.clone(), discovery.clone(), completed_attempt.clone()],
            &run_id,
        )
        .unwrap();
        assert_eq!(run.children_spans.len(), 1);
        assert_eq!(run.children_spans[0].name, "executor.execution");

        let active_attempt = make_span(
            "execution-active",
            Some("discovery"),
            "executor.execution",
            1_600,
            1_900,
            serde_json::json!({
                "dynamic.status":"Running",
                "step.attempt":0
            }),
            "Running",
        );
        let active_spans = vec![root.clone(), discovery, active_attempt, waiting];
        let run = build_span(&root, &active_spans, &run_id).unwrap();
        assert_eq!(run.children_spans.len(), 2);
        assert_eq!(run.children_spans[0].name, "executor.execution");
        assert_eq!(run.children_spans[1].name, "dummy");
    }

    #[test]
    fn invoke_readback_keeps_the_function_attempt_that_started_the_step() {
        let run_id = ulid::Ulid::new().to_string();
        let root = StoredSpan {
            span_id: "root".into(),
            trace_id: "trace-id".into(),
            dynamic_span_id: None,
            parent_span_id: None,
            name: "executor.run".into(),
            start_time: crate::run_trace::sqlite_timestamp(1_000),
            end_time: crate::run_trace::sqlite_timestamp(3_000),
            attributes: serde_json::json!({"dynamic.status":"Completed"}),
            status: Some("Completed".into()),
        };
        let invoke = StoredSpan {
            span_id: "invoke".into(),
            trace_id: "trace-id".into(),
            dynamic_span_id: None,
            parent_span_id: Some("root".into()),
            name: "executor.step".into(),
            start_time: crate::run_trace::sqlite_timestamp(2_000),
            end_time: crate::run_trace::sqlite_timestamp(2_500),
            attributes: serde_json::json!({
                "dynamic.status":"Completed",
                "step.id":"invoke-step",
                "step.name":"invoke",
                "step.op":"InvokeFunction",
                "step.attempt":1,
                "step.invoke.function.id":"child-function",
                "step.invoke.trigger.event.id":"01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "step.wait.expiry":1_800_000_030_000_i64,
                "step.wait.expired":false
            }),
            status: Some("Completed".into()),
        };

        let run = build_span(&root, &[root.clone(), invoke], &run_id).unwrap();
        assert_eq!(run.children_spans.len(), 1);
        let invoke = &run.children_spans[0];
        assert_eq!(invoke.name, "invoke");
        assert_eq!(invoke.attempts, Some(1));
        assert!(matches!(invoke.step_op, Some(TraceStepOp::Invoke)));
    }

    #[test]
    fn run_trace_exposes_only_the_first_finalization_sibling() {
        let run_id = ulid::Ulid::new().to_string();
        let make_span = |span_id: &str,
                         parent_span_id: Option<&str>,
                         name: &str,
                         start_ms: i64,
                         end_ms: i64,
                         attributes: serde_json::Value,
                         status: &str| StoredSpan {
            span_id: span_id.to_owned(),
            trace_id: "trace-id".to_owned(),
            dynamic_span_id: None,
            parent_span_id: parent_span_id.map(str::to_owned),
            name: name.to_owned(),
            start_time: crate::run_trace::sqlite_timestamp(start_ms),
            end_time: crate::run_trace::sqlite_timestamp(end_ms),
            attributes,
            status: Some(status.to_owned()),
        };
        let root = make_span(
            "root",
            None,
            "executor.run",
            1_000,
            5_000,
            serde_json::json!({"dynamic.status":"Completed"}),
            "Completed",
        );
        let discovery = make_span(
            "discovery",
            Some("root"),
            "executor.step.discovery",
            1_500,
            1_500,
            serde_json::json!({
                "dynamic.status":"Queued",
                "queued_at": 1_500,
                "direct.execution.group": true
            }),
            "Queued",
        );
        let execution = make_span(
            "execution",
            Some("discovery"),
            "executor.execution",
            2_000,
            2_500,
            serde_json::json!({
                "dynamic.status":"Completed",
                "step.attempt": 0,
                "is.function.output": true,
                "output.id":"attempt-output"
            }),
            "Completed",
        );
        let terminal = make_span(
            "terminal-finalization",
            Some("root"),
            "Finalization",
            3_000,
            3_100,
            serde_json::json!({"dynamic.status":"Completed"}),
            "Completed",
        );
        let spans = vec![root.clone(), discovery, execution, terminal];

        let run = build_span(&root, &spans, &run_id).unwrap();
        assert_eq!(
            run.children_spans
                .iter()
                .filter(|child| child.name == "Finalization")
                .count(),
            1
        );
        let finalization = run
            .children_spans
            .iter()
            .find(|child| child.name == "Finalization")
            .unwrap();
        assert_eq!(finalization.span_id, "discovery");
        assert_eq!(finalization.children_spans[0].name, "Attempt 0");
    }

    #[test]
    fn function_run_status_accepts_known_labels_case_insensitively() {
        assert_eq!(
            function_run_status(None).unwrap(),
            FunctionRunStatus::Running
        );
        for (stored, expected) in [
            ("cOmPlEtEd", FunctionRunStatus::Completed),
            ("FAILED", FunctionRunStatus::Failed),
            ("cancelled", FunctionRunStatus::Cancelled),
            ("rUnNiNg", FunctionRunStatus::Running),
            ("SCHEDULED", FunctionRunStatus::Queued),
            ("Skipped", FunctionRunStatus::Skipped),
        ] {
            assert_eq!(function_run_status(Some(stored)).unwrap(), expected);
        }
    }

    #[test]
    fn function_run_status_rejects_unknown_and_corrupt_labels() {
        for stored in ["Unknown", "Overflowed", "corrupt", ""] {
            assert!(
                function_run_status(Some(stored)).is_err(),
                "status {stored:?} should be rejected"
            );
        }
    }

    #[test]
    fn worker_connections_match_go_filter_count_and_cursor_ordering() {
        let app_a = Uuid::parse_str("00000000-0000-4000-8000-000000000001").unwrap();
        let app_b = Uuid::parse_str("00000000-0000-4000-8000-000000000002").unwrap();
        let connection = |millis: u64, app_id: Uuid, status: i32| WorkerConnectionSnapshot {
            id: ulid::Ulid::from_parts(millis, 0).to_string(),
            gateway_id: ulid::Ulid::from_parts(millis + 10, 0).to_string(),
            instance_id: format!("worker-{millis}"),
            worker_ip: "127.0.0.1".to_owned(),
            status,
            max_worker_concurrency: 128,
            connected_at_ms: millis as i64,
            last_heartbeat_at_ms: Some(millis as i64 + 10),
            disconnected_at_ms: None,
            app_id: Some(app_id),
            app_name: format!("app-{app_id}"),
            group_hash: format!("group-{millis}"),
            sdk_lang: "ts".to_owned(),
            sdk_version: "1.2.3".to_owned(),
            sdk_platform: "node".to_owned(),
            sync_id: Some(app_id),
            app_version: Some("build-1".to_owned()),
            function_count: 2,
            cpu_cores: 4,
            mem_bytes: 4096,
            os: "linux".to_owned(),
            disconnect_reason: None,
        };
        let snapshots = vec![
            connection(1_000, app_a, 1),
            connection(2_000, app_b, 1),
            connection(2_500, app_a, 0),
            connection(3_000, app_a, 1),
        ];
        let filter = || WorkerConnectionsFilter {
            from: Some(GraphqlTime(
                DateTime::<Utc>::from_timestamp_millis(1_000).unwrap(),
            )),
            until: Some(GraphqlTime(
                DateTime::<Utc>::from_timestamp_millis(3_000).unwrap(),
            )),
            time_field: Some(WorkerConnectionsOrderByField::Connected),
            status: Some(vec![WorkerConnectionStatus::Ready]),
            app_ids: None,
        };
        let order = || {
            vec![WorkerConnectionsOrderBy {
                field: WorkerConnectionsOrderByField::Connected,
                direction: WorkerConnectionsOrderByDirection::Desc,
            }]
        };

        let first =
            paginate_worker_connections(snapshots.clone(), 1, None, order(), filter()).unwrap();
        assert_eq!(first.total_count, 2);
        assert_eq!(first.edges.len(), 1);
        assert!(first.page_info.has_next_page);
        assert!(!first.page_info.has_previous_page);
        let first_edge = &first.edges[0];
        assert_eq!(first_edge.node.snapshot.id, snapshots[1].id);
        let cursor_bytes = base64::engine::general_purpose::STANDARD
            .decode(&first_edge.cursor)
            .unwrap();
        let cursor: WorkerConnectionPageCursor = serde_json::from_slice(&cursor_bytes).unwrap();
        assert_eq!(cursor.id, snapshots[1].id);
        assert_eq!(cursor.cursors["connected_at"].field, "connected_at");
        assert_eq!(cursor.cursors["connected_at"].value, 2_000);

        let second = paginate_worker_connections(
            snapshots.clone(),
            1,
            Some(first_edge.cursor.clone()),
            order(),
            filter(),
        )
        .unwrap();
        assert_eq!(second.total_count, 1);
        assert_eq!(second.edges.len(), 1);
        assert_eq!(second.edges[0].node.snapshot.id, snapshots[0].id);
        // Go reports a next page whenever the returned row count equals the
        // requested page size, including a full final page.
        assert!(second.page_info.has_next_page);
        assert_eq!(second.page_info.start_cursor, second.page_info.end_cursor);

        let app_filtered = paginate_worker_connections(
            snapshots,
            10,
            None,
            order(),
            WorkerConnectionsFilter {
                app_ids: Some(vec![GraphqlUuid(app_a)]),
                ..filter()
            },
        )
        .unwrap();
        assert_eq!(app_filtered.total_count, 1);
        assert_eq!(app_filtered.edges[0].node.snapshot.app_id, Some(app_a));

        let mut disconnected = connection(1_500, app_a, 4);
        disconnected.disconnected_at_ms = Some(1_500);
        let disconnected_filter = WorkerConnectionsFilter {
            from: Some(GraphqlTime(
                DateTime::<Utc>::from_timestamp_millis(1_000).unwrap(),
            )),
            until: Some(GraphqlTime(
                DateTime::<Utc>::from_timestamp_millis(2_000).unwrap(),
            )),
            time_field: Some(WorkerConnectionsOrderByField::Disconnected),
            status: None,
            app_ids: None,
        };
        let disconnected_page = paginate_worker_connections(
            vec![disconnected, connection(1_600, app_b, 1)],
            10,
            None,
            Vec::new(),
            disconnected_filter,
        )
        .unwrap();
        assert_eq!(disconnected_page.total_count, 1);
        assert_eq!(disconnected_page.edges.len(), 1);
        assert_eq!(
            disconnected_page.edges[0].node.snapshot.disconnected_at_ms,
            Some(1_500)
        );

        let mut no_heartbeat = connection(1_600, app_b, 1);
        no_heartbeat.last_heartbeat_at_ms = None;
        let heartbeat_page = paginate_worker_connections(
            vec![connection(1_500, app_a, 1), no_heartbeat],
            10,
            None,
            Vec::new(),
            WorkerConnectionsFilter {
                time_field: Some(WorkerConnectionsOrderByField::LastHeartbeat),
                ..filter()
            },
        )
        .unwrap();
        assert_eq!(heartbeat_page.total_count, 1);
        assert!(
            heartbeat_page.edges[0]
                .node
                .snapshot
                .last_heartbeat_at_ms
                .is_some()
        );
    }

    #[tokio::test]
    async fn app_and_function_sdl_matches_the_go_slice() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let schema = schema(db);
        let actual = schema.sdl();
        let go = format!("{GO_QUERY_SDL}\n{GO_MUTATIONS_SDL}\n{GO_SCHEMA_SDL}");

        for (kind, name, implemented) in [
            (
                "type",
                "Mutation",
                &[
                    "createApp",
                    "invokeFunction",
                    "cancelRun",
                    "rerun",
                    "updateApp",
                    "deleteApp",
                    "deleteAppByName",
                ][..],
            ),
            (
                "type",
                "Query",
                &[
                    "stream",
                    "event",
                    "events",
                    "eventV2",
                    "eventsV2",
                    "apps",
                    "app",
                    "functions",
                    "functionBySlug",
                    "functionRun",
                    "runs",
                    "run",
                    "runTrigger",
                    "runTraceSpanOutputByID",
                    "runTrace",
                    "workerConnections",
                    "workerConnection",
                ][..],
            ),
            (
                "type",
                "StreamItem",
                &["id", "trigger", "type", "createdAt", "runs", "inBatch"][..],
            ),
            ("enum", "StreamType", &["EVENT", "CRON"][..]),
            (
                "input",
                "StreamQuery",
                &["after", "before", "limit", "includeInternalEvents"][..],
            ),
            ("input", "EventsQuery", &["workspaceId", "lastEventId"][..]),
            (
                "type",
                "ConnectV1WorkerConnection",
                &[
                    "id",
                    "gatewayId",
                    "instanceId",
                    "workerIp",
                    "maxWorkerConcurrency",
                    "appName",
                    "appID",
                    "app",
                    "connectedAt",
                    "lastHeartbeatAt",
                    "disconnectedAt",
                    "disconnectReason",
                    "status",
                    "groupHash",
                    "sdkLang",
                    "sdkVersion",
                    "sdkPlatform",
                    "syncId",
                    "buildId",
                    "appVersion",
                    "functionCount",
                    "cpuCores",
                    "memBytes",
                    "os",
                ][..],
            ),
            (
                "type",
                "ConnectV1WorkerConnectionsConnection",
                &["edges", "pageInfo", "totalCount"][..],
            ),
            (
                "type",
                "ConnectV1WorkerConnectionEdge",
                &["node", "cursor"][..],
            ),
            (
                "input",
                "ConnectV1WorkerConnectionsFilter",
                &["from", "until", "timeField", "status", "appIDs"][..],
            ),
            (
                "input",
                "ConnectV1WorkerConnectionsOrderBy",
                &["field", "direction"][..],
            ),
            (
                "enum",
                "ConnectV1ConnectionStatus",
                &[
                    "CONNECTED",
                    "READY",
                    "DRAINING",
                    "DISCONNECTING",
                    "DISCONNECTED",
                ][..],
            ),
            (
                "enum",
                "ConnectV1WorkerConnectionsOrderByField",
                &["CONNECTED_AT", "LAST_HEARTBEAT_AT", "DISCONNECTED_AT"][..],
            ),
            (
                "enum",
                "ConnectV1WorkerConnectionsOrderByDirection",
                &["ASC", "DESC"][..],
            ),
            (
                "type",
                "App",
                &[
                    "id",
                    "externalID",
                    "name",
                    "sdkLanguage",
                    "sdkVersion",
                    "framework",
                    "url",
                    "checksum",
                    "error",
                    "functions",
                    "method",
                    "appVersion",
                    "sdkFeatureReadiness",
                    "connected",
                    "functionCount",
                    "autodiscovered",
                ][..],
            ),
            (
                "type",
                "Function",
                &[
                    "id",
                    "name",
                    "slug",
                    "failureHandler",
                    "config",
                    "configuration",
                    "concurrency",
                    "triggers",
                    "url",
                    "appID",
                    "app",
                ][..],
            ),
            (
                "type",
                "FunctionConfiguration",
                &[
                    "cancellations",
                    "retries",
                    "priority",
                    "eventsBatch",
                    "concurrency",
                    "rateLimit",
                    "debounce",
                    "throttle",
                    "singleton",
                ][..],
            ),
            (
                "type",
                "CancellationConfiguration",
                &["event", "timeout", "condition"][..],
            ),
            ("type", "RetryConfiguration", &["value", "isDefault"][..]),
            (
                "type",
                "EventsBatchConfiguration",
                &["maxSize", "timeout", "key"][..],
            ),
            (
                "type",
                "ConcurrencyConfiguration",
                &["scope", "limit", "key"][..],
            ),
            (
                "type",
                "ConcurrencyLimitConfiguration",
                &["value", "isPlanLimit"][..],
            ),
            (
                "type",
                "RateLimitConfiguration",
                &["limit", "period", "key"][..],
            ),
            ("type", "DebounceConfiguration", &["period", "key"][..]),
            (
                "type",
                "ThrottleConfiguration",
                &["burst", "key", "limit", "period"][..],
            ),
            ("type", "SingletonConfiguration", &["mode", "key"][..]),
            (
                "type",
                "SDKFeatureReadiness",
                &["aiMetadataExtraction", "extendedTraces"][..],
            ),
            ("type", "SDKFeatureStatus", &["ready", "reason"][..]),
            ("enum", "AppMethod", &["SERVE", "CONNECT", "API"][..]),
            ("input", "CreateAppInput", &["url"][..]),
            ("input", "RerunFromStepInput", &["stepID", "input"][..]),
            ("input", "AppsFilterV1", &["method"][..]),
            (
                "input",
                "EventsFilter",
                &[
                    "eventNames",
                    "from",
                    "includeInternalEvents",
                    "query",
                    "until",
                ][..],
            ),
            (
                "type",
                "Event",
                &[
                    "id",
                    "externalID",
                    "name",
                    "createdAt",
                    "payload",
                    "status",
                    "pendingRuns",
                    "raw",
                    "functionRuns",
                ][..],
            ),
            (
                "enum",
                "EventStatus",
                &[
                    "RUNNING",
                    "COMPLETED",
                    "PAUSED",
                    "FAILED",
                    "PARTIALLY_FAILED",
                    "NO_FUNCTIONS",
                ][..],
            ),
            (
                "type",
                "EventV2",
                &[
                    "envID",
                    "id",
                    "idempotencyKey",
                    "name",
                    "occurredAt",
                    "raw",
                    "receivedAt",
                    "runs",
                    "source",
                    "version",
                ][..],
            ),
            ("type", "EventSource", &["id", "name", "sourceKind"][..]),
            (
                "type",
                "EventsConnection",
                &["edges", "pageInfo", "totalCount"][..],
            ),
            ("type", "EventsEdge", &["node", "cursor"][..]),
            (
                "type",
                "PageInfo",
                &["hasNextPage", "hasPreviousPage", "startCursor", "endCursor"][..],
            ),
            ("input", "EventQuery", &["workspaceId", "eventId"][..]),
            (
                "input",
                "FunctionQuery",
                &["workspaceId", "functionSlug"][..],
            ),
            (
                "type",
                "FunctionRun",
                &[
                    "id",
                    "functionID",
                    "function",
                    "event",
                    "events",
                    "status",
                    "waitingFor",
                    "pendingSteps",
                    "startedAt",
                    "finishedAt",
                    "batchID",
                    "batchCreatedAt",
                    "output",
                    "history",
                    "historyItemOutput",
                    "eventID",
                    "cron",
                ][..],
            ),
            (
                "enum",
                "HistoryType",
                &[
                    "FunctionCancelled",
                    "FunctionCompleted",
                    "FunctionFailed",
                    "FunctionScheduled",
                    "FunctionStarted",
                    "FunctionStatusUpdated",
                    "None",
                    "StepCompleted",
                    "StepErrored",
                    "StepFailed",
                    "StepScheduled",
                    "StepSleeping",
                    "StepStarted",
                    "StepWaiting",
                ][..],
            ),
            (
                "enum",
                "HistoryStepType",
                &["Run", "Send", "Sleep", "Wait"][..],
            ),
            (
                "type",
                "RunHistoryItem",
                &[
                    "attempt",
                    "cancel",
                    "createdAt",
                    "functionVersion",
                    "groupID",
                    "id",
                    "result",
                    "sleep",
                    "stepName",
                    "stepType",
                    "type",
                    "url",
                    "waitForEvent",
                    "waitResult",
                    "invokeFunction",
                    "invokeFunctionResult",
                ][..],
            ),
            (
                "type",
                "RunHistoryCancel",
                &["eventID", "expression", "userID"][..],
            ),
            (
                "type",
                "RunHistoryResult",
                &[
                    "durationMS",
                    "errorCode",
                    "framework",
                    "platform",
                    "sdkLanguage",
                    "sdkVersion",
                    "sizeBytes",
                ][..],
            ),
            ("type", "RunHistorySleep", &["until"][..]),
            (
                "type",
                "RunHistoryWaitForEvent",
                &["eventName", "expression", "timeout"][..],
            ),
            ("type", "RunHistoryWaitResult", &["eventID", "timeout"][..]),
            (
                "type",
                "RunHistoryInvokeFunction",
                &["eventID", "functionID", "correlationID", "timeout"][..],
            ),
            (
                "type",
                "RunHistoryInvokeFunctionResult",
                &["eventID", "timeout", "runID"][..],
            ),
            (
                "type",
                "StepEventWait",
                &["eventName", "expression", "expiryTime"][..],
            ),
            (
                "enum",
                "FunctionRunStatus",
                &[
                    "COMPLETED",
                    "FAILED",
                    "CANCELLED",
                    "RUNNING",
                    "QUEUED",
                    "SKIPPED",
                ][..],
            ),
            (
                "type",
                "FunctionRunV2",
                &[
                    "id",
                    "appID",
                    "app",
                    "functionID",
                    "function",
                    "traceID",
                    "queuedAt",
                    "startedAt",
                    "endedAt",
                    "status",
                    "isBatch",
                    "batchCreatedAt",
                    "cronSchedule",
                    "trace",
                    "eventName",
                    "defers",
                    "siblingDefers",
                    "deferredFrom",
                    "isDeferred",
                ][..],
            ),
            (
                "type",
                "RunDefer",
                &[
                    "hashedDeferID",
                    "userlandDeferID",
                    "fnSlug",
                    "status",
                    "function",
                    "runID",
                    "run",
                ][..],
            ),
            (
                "enum",
                "RunDeferStatus",
                &["SCHEDULED", "ABORTED", "REJECTED"][..],
            ),
            ("type", "RunDeferredFrom", &["runID", "function", "run"][..]),
            (
                "type",
                "RunsV2Connection",
                &["edges", "pageInfo", "totalCount"][..],
            ),
            ("type", "FunctionRunV2Edge", &["node", "cursor"][..]),
            (
                "input",
                "RunsFilterV2",
                &[
                    "from",
                    "until",
                    "timeField",
                    "status",
                    "functionIDs",
                    "appIDs",
                    "isDeferred",
                    "query",
                ][..],
            ),
            ("input", "RunsV2OrderBy", &["field", "direction"][..]),
            (
                "enum",
                "RunsV2OrderByField",
                &["QUEUED_AT", "STARTED_AT", "ENDED_AT"][..],
            ),
            ("enum", "RunsOrderByDirection", &["ASC", "DESC"][..]),
            (
                "type",
                "RunTraceSpan",
                &[
                    "runID",
                    "spanID",
                    "traceID",
                    "name",
                    "status",
                    "attempts",
                    "duration",
                    "outputID",
                    "queuedAt",
                    "scheduledAt",
                    "startedAt",
                    "endedAt",
                    "childrenSpans",
                    "stepOp",
                    "stepType",
                    "stepID",
                    "stepInfo",
                    "groupID",
                    "groupKind",
                    "origin",
                    "isUserland",
                    "userlandSpan",
                    "metadata",
                    "response",
                    "skipReason",
                    "skipExistingRunID",
                    "isRoot",
                    "parentSpanID",
                    "debugRunID",
                    "debugSessionID",
                ][..],
            ),
            (
                "type",
                "RunTraceSpanOutput",
                &["input", "data", "error"][..],
            ),
            (
                "type",
                "UserlandSpan",
                &[
                    "spanName",
                    "spanKind",
                    "serviceName",
                    "resourceAttrs",
                    "scopeName",
                    "scopeVersion",
                    "spanAttrs",
                ][..],
            ),
            (
                "type",
                "SpanMetadata",
                &["scope", "kind", "values", "updatedAt"][..],
            ),
            (
                "type",
                "RunTraceSpanResponseInfo",
                &["statusCode", "headers"][..],
            ),
            (
                "type",
                "RunTraceTrigger",
                &[
                    "eventName",
                    "IDs",
                    "payloads",
                    "timestamp",
                    "isBatch",
                    "batchID",
                    "cron",
                ][..],
            ),
            (
                "type",
                "StepError",
                &["message", "name", "stack", "cause"][..],
            ),
            (
                "enum",
                "RunTraceSpanStatus",
                &[
                    "FAILED",
                    "QUEUED",
                    "RUNNING",
                    "COMPLETED",
                    "WAITING",
                    "CANCELLED",
                    "SKIPPED",
                ][..],
            ),
            (
                "enum",
                "StepOp",
                &[
                    "INVOKE",
                    "RUN",
                    "SLEEP",
                    "WAIT_FOR_EVENT",
                    "AI_GATEWAY",
                    "WAIT_FOR_SIGNAL",
                ][..],
            ),
            ("type", "RunStepInfo", &["type"][..]),
            ("type", "SleepStepInfo", &["sleepUntil"][..]),
            (
                "type",
                "WaitForEventStepInfo",
                &[
                    "eventName",
                    "expression",
                    "timeout",
                    "foundEventID",
                    "timedOut",
                ][..],
            ),
            (
                "type",
                "WaitForSignalStepInfo",
                &["signal", "timeout", "timedOut"][..],
            ),
            (
                "input",
                "FunctionRunQuery",
                &["workspaceId", "functionRunId"][..],
            ),
        ] {
            let expected = fields(&go, kind, name);
            let actual = fields(&actual, kind, name);
            let expected_slice: BTreeMap<_, _> = expected
                .into_iter()
                .filter(|(field, _)| implemented.contains(&field.as_str()))
                .collect();
            assert_eq!(actual, expected_slice, "SDL mismatch for {kind} {name}");
        }
    }

    #[tokio::test]
    async fn query_depth_and_complexity_are_bounded() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let schema: GraphSchema = schema(db);
        let mut nested_function = "id".to_owned();
        for _ in 0..((MAX_QUERY_DEPTH - 1) / 2) {
            nested_function = format!("app {{ functions {{ {nested_function} }} }}");
        }
        let deep = schema
            .execute(format!(
                "{{ apps {{ functions {{ {nested_function} }} }} }}"
            ))
            .await;
        assert!(
            deep.errors
                .iter()
                .any(|error| error.message == "Query is nested too deep."),
            "adversarial nested selection must hit the depth cap: {:?}",
            deep.errors
        );

        let aliases = (0..(MAX_QUERY_COMPLEXITY / 2 + 1))
            .map(|index| format!("f{index}: functions {{ id }}"))
            .collect::<Vec<_>>()
            .join(" ");
        let complex = schema.execute(format!("{{ {aliases} }}")).await;
        assert!(
            complex
                .errors
                .iter()
                .any(|error| error.message == "Query is too complex."),
            "adversarial aliases must hit the complexity cap: {:?}",
            complex.errors
        );
    }

    #[tokio::test]
    async fn run_trigger_preserves_batch_order_and_skips_missing_event_payloads() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = ulid::Ulid::new().to_string();
        let run_bytes = ulid::Ulid::from_string(&run_id).unwrap().to_bytes();
        let batch_id = ulid::Ulid::from_parts(1_800_000_000_000, 9).to_string();
        let batch_bytes = ulid::Ulid::from_string(&batch_id).unwrap().to_bytes();
        let first = ulid::Ulid::from_parts(1_799_999_997_000, 3);
        let missing = ulid::Ulid::from_parts(1_799_999_996_000, 2);
        let second = ulid::Ulid::from_parts(1_799_999_998_000, 4);
        let identity = crate::run_trace::RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let timestamp = 1_800_000_000_000;
        // Insert in descending internal-ID order to ensure payload order is
        // not accidentally made dependent on ULID generation. Go's SQLite
        // `GetEventsByInternalIDs` query has no ORDER BY, so only trigger IDs
        // have an API order guarantee.
        for (id, external_id, event_data, event_user) in [
            (second, "batch-second", r#"{"order":2}"#, "{}"),
            (
                first,
                "batch-first",
                r#"{"order":1}"#,
                r#"{"region":"west"}"#,
            ),
        ] {
            sqlx::query(
                "INSERT INTO events
                 (internal_id, event_id, event_name, event_data, event_user, event_v, event_ts)
                 VALUES (?, ?, ?, ?, ?, NULL, ?)",
            )
            .bind(id.to_bytes().as_slice())
            .bind(external_id)
            .bind("api/batch.event")
            .bind(event_data)
            .bind(event_user)
            .bind(crate::run_trace::sqlite_timestamp(id.timestamp_ms() as i64))
            .execute(&db)
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO function_runs
             (run_id, function_id, function_version, trigger_type, event_id, batch_id, cron, workspace_id)
             VALUES (?, ?, 1, 'batch', ?, ?, NULL, ?)",
        )
        .bind(run_bytes.as_slice())
        .bind(&identity.function_id)
        .bind(first.to_bytes().as_slice())
        .bind(batch_bytes.as_slice())
        .bind(&identity.workspace_id)
        .execute(&db)
        .await
        .unwrap();
        let ordered_ids = format!("{second},{missing},{first}");
        sqlx::query(
            "INSERT INTO event_batches (id, run_id, started_at, event_ids)
             VALUES (?, ?, ?, ?)",
        )
        .bind(&batch_id)
        .bind(&run_id)
        .bind(crate::run_trace::sqlite_timestamp(timestamp))
        .bind(ordered_ids.as_bytes())
        .execute(&db)
        .await
        .unwrap();
        crate::run_trace::start_run(&db, &identity, timestamp - 100, timestamp)
            .await
            .unwrap();

        let schema = schema(db.clone());
        let response = schema
            .execute(format!(
                "{{ runTrigger(runID: \"{run_id}\") {{ eventName IDs payloads timestamp isBatch batchID cron }} }}"
            ))
            .await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        let value = response.data.into_json().unwrap();
        let trigger = &value["runTrigger"];
        assert_eq!(trigger["eventName"], "api/batch.event");
        assert_eq!(trigger["isBatch"], true);
        assert_eq!(trigger["batchID"], batch_id);
        assert_eq!(trigger["cron"], serde_json::Value::Null);
        assert_eq!(trigger["IDs"][0], second.to_string());
        assert_eq!(trigger["IDs"][1], missing.to_string());
        assert_eq!(trigger["IDs"][2], first.to_string());
        assert_eq!(trigger["payloads"].as_array().unwrap().len(), 2);
        let mut payloads = trigger["payloads"]
            .as_array()
            .unwrap()
            .iter()
            .map(|payload| payload.as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        payloads.sort();
        let mut expected_payloads = vec![
            "{\"id\":\"batch-first\",\"name\":\"api/batch.event\",\"data\":{\"order\":1},\"ts\":1799999997000,\"user\":{\"region\":\"west\"}}".to_owned(),
            "{\"id\":\"batch-second\",\"name\":\"api/batch.event\",\"data\":{\"order\":2},\"ts\":1799999998000}".to_owned(),
        ];
        expected_payloads.sort();
        assert_eq!(payloads, expected_payloads);
        assert_eq!(
            trigger["timestamp"],
            super::time_from_ms(missing.timestamp_ms() as i64)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        );

        let single_run_id = ulid::Ulid::new().to_string();
        let single_run_bytes = ulid::Ulid::from_string(&single_run_id).unwrap().to_bytes();
        sqlx::query(
            "INSERT INTO function_runs
             (run_id, function_id, function_version, trigger_type, event_id, batch_id, cron, workspace_id)
             VALUES (?, ?, 1, 'event', ?, NULL, NULL, ?)",
        )
        .bind(single_run_bytes.as_slice())
        .bind(&identity.function_id)
        .bind(second.to_bytes().as_slice())
        .bind(&identity.workspace_id)
        .execute(&db)
        .await
        .unwrap();
        let single_identity = crate::run_trace::RunIdentity {
            run_id: single_run_id.clone(),
            ..identity
        };
        crate::run_trace::start_run(&db, &single_identity, timestamp - 100, timestamp)
            .await
            .unwrap();
        let response = schema
            .execute(format!(
                "{{ runTrigger(runID: \"{single_run_id}\") {{ eventName IDs payloads isBatch batchID cron }} }}"
            ))
            .await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        let single = response.data.into_json().unwrap()["runTrigger"].clone();
        assert_eq!(single["eventName"], "api/batch.event");
        assert_eq!(single["IDs"][0], second.to_string());
        assert_eq!(single["payloads"].as_array().unwrap().len(), 1);
        assert_eq!(single["isBatch"], false);
        assert_eq!(single["batchID"], serde_json::Value::Null);
        assert_eq!(single["cron"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn run_trace_query_reads_persisted_root_step_and_cancel_status() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = ulid::Ulid::new().to_string();
        let identity = crate::run_trace::RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        crate::run_trace::start_run(&db, &identity, started_at - 100, started_at)
            .await
            .unwrap();
        crate::run_trace::record_step(
            &db,
            &identity,
            "do-something",
            "do something",
            1,
            started_at + 10,
            started_at + 20,
            Some("true"),
        )
        .await
        .unwrap();
        crate::run_trace::finish_step(&db, &run_id, "do-something", 1, started_at + 20)
            .await
            .unwrap();
        crate::run_trace::record_waiting_step(
            &db,
            &identity,
            "delay",
            "delay",
            1,
            started_at + 30,
            crate::run_trace::WaitingStep::Sleep {
                sleep_until_ms: started_at + 2_030,
            },
        )
        .await
        .unwrap();
        crate::run_trace::record_waiting_step(
            &db,
            &identity,
            "delay",
            "delay",
            1,
            started_at + 30,
            crate::run_trace::WaitingStep::Sleep {
                sleep_until_ms: started_at + 2_030,
            },
        )
        .await
        .unwrap();
        crate::run_trace::mark_step_waiting(&db, &run_id, "delay", 1)
            .await
            .unwrap();
        crate::run_trace::finish_sleep(&db, &run_id, "delay", 1, started_at + 2_030)
            .await
            .unwrap();
        crate::run_trace::record_waiting_step(
            &db,
            &identity,
            "wait1",
            "wait1",
            1,
            started_at + 40,
            crate::run_trace::WaitingStep::WaitForEvent {
                event_name: "api/new.event",
                expression: Some("async.data.ready == true"),
                timeout_ms: started_at + 5_040,
            },
        )
        .await
        .unwrap();
        crate::run_trace::record_waiting_step(
            &db,
            &identity,
            "wait1",
            "wait1",
            1,
            started_at + 40,
            crate::run_trace::WaitingStep::WaitForEvent {
                event_name: "api/new.event",
                expression: Some("async.data.ready == true"),
                timeout_ms: started_at + 5_040,
            },
        )
        .await
        .unwrap();
        crate::run_trace::mark_step_waiting(&db, &run_id, "wait1", 1)
            .await
            .unwrap();
        let found_event_id = ulid::Ulid::new().to_string();
        let event_output = serde_json::json!({
            "id": found_event_id.clone(),
            "name": "api/new.event",
            "data": {"ready": true}
        })
        .to_string();
        let mut connection = db.acquire().await.unwrap();
        crate::run_trace::finish_wait_for_pause_in(
            &mut connection,
            &run_id,
            "wait1",
            started_at + 2_040,
            &found_event_id,
            &event_output,
        )
        .await
        .unwrap();
        drop(connection);

        let invoke_span_id = "invoke-span";
        let invoke_function_id = "target-function";
        let invoke_trigger_event_id = ulid::Ulid::new().to_string();
        let invoke_return_event_id = ulid::Ulid::new().to_string();
        let invoke_run_id = ulid::Ulid::new().to_string();
        let invoke_timeout_ms = started_at + 10_000;
        let invoke_attributes = serde_json::json!({
            "dynamic.status": "Completed",
            "step.op": "InvokeFunction",
            "step.id": "invoke-step",
            "_inngest.step.invoke.function.id": invoke_function_id,
            "_inngest.step.invoke.trigger.event.id": invoke_trigger_event_id,
            "_inngest.step.invoke.finish.event.id": invoke_return_event_id,
            "_inngest.step.invoke.run.id": invoke_run_id,
            "_inngest.step.wait.expiry": invoke_timeout_ms.to_string(),
            "_inngest.step.wait.expired": "false",
        });
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, links, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status, input, event_ids)
             VALUES (?, ?, ?, 'executor.step', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, 'Completed', NULL, NULL)",
        )
        .bind(invoke_span_id)
        .bind(crate::run_trace::trace_id(&run_id))
        .bind(crate::run_trace::root_span_id(&run_id))
        .bind(crate::run_trace::sqlite_timestamp(started_at + 50))
        .bind(crate::run_trace::sqlite_timestamp(started_at + 60))
        .bind(invoke_attributes.to_string())
        .bind(invoke_span_id)
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(&run_id)
        .bind(&identity.workspace_id)
        .execute(&db)
        .await
        .unwrap();
        let incomplete_invoke_attributes = serde_json::json!({
            "dynamic.status": "Invoking",
            "step.op": "InvokeFunction",
            "step.id": "invoke-incomplete",
        });
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, links, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status, input, event_ids)
             VALUES (?, ?, ?, 'executor.step', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, 'Invoking', NULL, NULL)",
        )
        .bind("invoke-incomplete-span")
        .bind(crate::run_trace::trace_id(&run_id))
        .bind(crate::run_trace::root_span_id(&run_id))
        .bind(crate::run_trace::sqlite_timestamp(started_at + 70))
        .bind(crate::run_trace::sqlite_timestamp(started_at + 70))
        .bind(incomplete_invoke_attributes.to_string())
        .bind("invoke-incomplete-span")
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(&run_id)
        .bind(&identity.workspace_id)
        .execute(&db)
        .await
        .unwrap();
        crate::run_trace::finish_run(
            &db,
            &run_id,
            crate::run_trace::RUN_CANCELLED,
            started_at + 2_050,
            Some(b"true"),
        )
        .await
        .unwrap();

        let schema = schema(db);
        let response = schema
            .execute(format!(
                "{{
                    run(runID: \"{run_id}\") {{
                        status traceID isBatch batchCreatedAt cronSchedule queuedAt startedAt endedAt
                        trace {{
                            name runID status attempts isRoot parentSpanID spanID stepID
                            startedAt endedAt duration outputID stepOp
                            stepInfo {{
                                __typename
                                ... on RunStepInfo {{ type }}
                                ... on InvokeStepInfo {{ triggeringEventID functionID timeout returnEventID runID timedOut }}
                                ... on SleepStepInfo {{ sleepUntil }}
                                ... on WaitForEventStepInfo {{ eventName expression timeout foundEventID timedOut }}
                            }}
                            childrenSpans {{
                                name runID status attempts isRoot parentSpanID spanID stepID
                                startedAt endedAt duration outputID stepOp
                                stepInfo {{
                                    __typename
                                    ... on RunStepInfo {{ type }}
                                    ... on InvokeStepInfo {{ triggeringEventID functionID timeout returnEventID runID timedOut }}
                                    ... on SleepStepInfo {{ sleepUntil }}
                                    ... on WaitForEventStepInfo {{ eventName expression timeout foundEventID timedOut }}
                                }}
                                childrenSpans {{ name status }}
                            }}
                        }}
                    }}
                }}"
            ))
            .await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        let value = response.data.into_json().unwrap();
        assert_eq!(value["run"]["status"], "CANCELLED");
        assert_eq!(value["run"]["traceID"], crate::run_trace::trace_id(&run_id));
        assert_eq!(
            value["run"]["queuedAt"],
            super::time_from_ms(started_at - 100)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        );
        assert_ne!(value["run"]["endedAt"], serde_json::Value::Null);
        assert_eq!(value["run"]["trace"]["name"], "executor.run");
        assert_eq!(value["run"]["trace"]["status"], "CANCELLED");
        assert!(value["run"]["trace"]["isRoot"].as_bool().unwrap());
        let child = &value["run"]["trace"]["childrenSpans"][0];
        assert_eq!(child["name"], "do something");
        assert_eq!(child["status"], "COMPLETED");
        assert_eq!(child["stepOp"], "RUN");
        assert_eq!(child["stepInfo"]["__typename"], "RunStepInfo");
        assert_eq!(child["stepID"], "do-something");
        assert_eq!(child["parentSpanID"], value["run"]["trace"]["spanID"]);
        let sleep = &value["run"]["trace"]["childrenSpans"][1];
        assert_eq!(sleep["name"], "delay");
        assert_eq!(sleep["stepOp"], "SLEEP");
        assert_eq!(sleep["status"], "COMPLETED");
        assert_eq!(sleep["stepInfo"]["__typename"], "SleepStepInfo");
        assert_eq!(
            sleep["stepInfo"]["sleepUntil"],
            super::time_from_ms(started_at + 2_030)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        );
        let wait = &value["run"]["trace"]["childrenSpans"][2];
        assert_eq!(wait["name"], "wait1");
        assert_eq!(wait["stepOp"], "WAIT_FOR_EVENT");
        assert_eq!(wait["status"], "COMPLETED");
        assert_eq!(wait["stepInfo"]["__typename"], "WaitForEventStepInfo");
        assert_eq!(wait["stepInfo"]["eventName"], "api/new.event");
        assert_eq!(wait["stepInfo"]["expression"], "async.data.ready == true");
        assert_eq!(wait["stepInfo"]["foundEventID"], found_event_id);
        assert_eq!(wait["stepInfo"]["timedOut"], false);
        let invoke = &value["run"]["trace"]["childrenSpans"][3];
        assert_eq!(invoke["stepOp"], "INVOKE");
        assert_eq!(invoke["stepInfo"]["__typename"], "InvokeStepInfo");
        assert_eq!(
            invoke["stepInfo"]["triggeringEventID"],
            invoke_trigger_event_id
        );
        assert_eq!(invoke["stepInfo"]["functionID"], invoke_function_id);
        assert_eq!(
            invoke["stepInfo"]["timeout"],
            super::time_from_ms(invoke_timeout_ms)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        );
        assert_eq!(invoke["stepInfo"]["returnEventID"], invoke_return_event_id);
        assert_eq!(invoke["stepInfo"]["runID"], invoke_run_id);
        assert_eq!(invoke["stepInfo"]["timedOut"], false);
        let incomplete_invoke = &value["run"]["trace"]["childrenSpans"][4];
        assert_eq!(incomplete_invoke["stepOp"], "INVOKE");
        assert_eq!(incomplete_invoke["stepInfo"], serde_json::Value::Null);
        assert!(child["childrenSpans"].as_array().unwrap().is_empty());

        let root_output_id = value["run"]["trace"]["outputID"].as_str().unwrap();
        let output = schema
            .execute(format!(
                "{{ runTraceSpanOutputByID(outputID: \"{root_output_id}\") {{ data input error {{ name message stack }} }} }}"
            ))
            .await;
        assert!(output.errors.is_empty(), "{:?}", output.errors);
        let output = output.data.into_json().unwrap();
        assert_eq!(output["runTraceSpanOutputByID"]["data"], "true");

        let wait_output_id = wait["outputID"].as_str().unwrap();
        let output = schema
            .execute(format!(
                "{{ runTraceSpanOutputByID(outputID: \"{wait_output_id}\") {{ data }} }}"
            ))
            .await;
        assert!(output.errors.is_empty(), "{:?}", output.errors);
        assert!(
            output.data.into_json().unwrap()["runTraceSpanOutputByID"]["data"]
                .as_str()
                .unwrap()
                .contains("api/new.event")
        );

        let malformed = schema
            .execute("{ runTraceSpanOutputByID(outputID: \"%%%\") { data } }")
            .await;
        assert!(!malformed.errors.is_empty());

        let wrong_run_id = crate::run_trace::span_output_id(
            &ulid::Ulid::new().to_string(),
            &crate::run_trace::trace_id(&run_id),
            &crate::run_trace::root_span_id(&run_id),
        );
        let mismatched = schema
            .execute(format!(
                "{{ runTraceSpanOutputByID(outputID: \"{wrong_run_id}\") {{ data }} }}"
            ))
            .await;
        assert!(!mismatched.errors.is_empty());
    }

    fn fields(sdl: &str, kind: &str, name: &str) -> BTreeMap<String, String> {
        let marker = format!("{kind} {name} {{");
        let start = sdl
            .find(&marker)
            .unwrap_or_else(|| panic!("missing {marker} in SDL:\n{sdl}"));
        let open = sdl[start..].find('{').unwrap() + start;
        let close = sdl[open..].find('}').unwrap() + open;
        let body = &sdl[open + 1..close];
        if kind == "enum" {
            return body
                .lines()
                .filter_map(|line| {
                    let line = line.split('#').next()?.trim();
                    (!line.is_empty() && !line.starts_with('"'))
                        .then(|| (line.to_owned(), String::new()))
                })
                .collect();
        }

        let mut result = BTreeMap::new();
        let mut declaration = String::new();
        let mut parens = 0_i32;
        for raw_line in body.lines() {
            let line = raw_line.split('#').next().unwrap_or_default().trim();
            if line.is_empty() || line.starts_with('"') {
                continue;
            }
            if !declaration.is_empty() {
                declaration.push(' ');
            }
            declaration.push_str(line);
            for character in line.chars() {
                match character {
                    '(' => parens += 1,
                    ')' => parens -= 1,
                    _ => {}
                }
            }
            if parens != 0 {
                continue;
            }

            let (field, signature) = declaration
                .split_once(':')
                .unwrap_or_else(|| panic!("malformed SDL field: {declaration}"));
            let field = field.trim().split('(').next().unwrap().trim();
            let signature = signature
                .split(|character: char| character.is_whitespace() || character == ',')
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
                .replace(" )", ")")
                .replace("( ", "(");
            result.insert(field.to_owned(), signature);
            declaration.clear();
        }
        assert!(
            declaration.is_empty(),
            "unterminated SDL field: {declaration}"
        );
        result
    }
}
