//! The first slice of Go's `pkg/coreapi` GraphQL API: app and function reads.
use async_graphql::{
    Context, EmptyMutation, EmptySubscription, Enum, Error, ID, InputObject, Object, Request,
    Schema,
    http::{GraphQLPlaygroundConfig, parse_query_string, playground_source},
};
use axum::{
    body::to_bytes,
    extract::State,
    http::{Method, StatusCode, header},
    response::{Html, IntoResponse, Response as HttpResponse},
};
use sqlx::{Row, SqlitePool, sqlite::SqliteRow};
use ulid::Ulid;
use uuid::Uuid;

use crate::AppState;

const MAX_QUERY_DEPTH: usize = 8;
const MAX_QUERY_COMPLEXITY: usize = 256;
const MAX_REQUEST_BYTES: usize = 1_048_576;

pub(crate) type GraphSchema = Schema<QueryRoot, EmptyMutation, EmptySubscription>;

pub(crate) fn schema(db: SqlitePool) -> GraphSchema {
    Schema::build(QueryRoot, EmptyMutation, EmptySubscription)
        .data(db)
        .limit_depth(MAX_QUERY_DEPTH)
        .limit_complexity(MAX_QUERY_COMPLEXITY)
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

#[Object(name = "Query")]
impl QueryRoot {
    async fn apps(
        &self,
        ctx: &Context<'_>,
        filter: Option<AppsFilterV1>,
    ) -> async_graphql::Result<Vec<App>> {
        let db = ctx.data::<SqlitePool>()?;
        let rows = match filter.and_then(|filter| filter.method) {
            Some(method) => {
                sqlx::query(
                    "SELECT id, name FROM apps
                     WHERE archived_at IS NULL AND method = ? ORDER BY id ASC",
                )
                .bind(method.as_str())
                .fetch_all(db)
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT id, name FROM apps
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
            "SELECT id, name, slug, app_id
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
        let db = ctx.data::<SqlitePool>()?;
        let row = sqlx::query(
            "SELECT finish.status AS finish_status, finish.output AS finish_output
             FROM function_runs run
             LEFT JOIN function_finishes finish ON finish.run_id = run.run_id
             WHERE run.run_id = ? LIMIT 1",
        )
        .bind(run_id.to_bytes().as_slice())
        .fetch_optional(db)
        .await?
        .ok_or_else(|| Error::new("function run not found"))?;
        let stored_status: Option<String> = row.try_get("finish_status")?;
        let output: Option<String> = row.try_get("finish_output")?;
        let status = function_run_status(stored_status.as_deref())?;
        Ok(Some(FunctionRun {
            status: Some(status),
            output,
        }))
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
struct FunctionRunQuery {
    #[graphql(default_with = "local_workspace_id()")]
    workspace_id: ID,
    function_run_id: ID,
}

fn local_workspace_id() -> ID {
    ID::from("local")
}

struct App {
    id: String,
    name: String,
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

    async fn functions(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<Function>> {
        load_functions(ctx.data::<SqlitePool>()?, Some(&self.id)).await
    }
}

struct Function {
    id: String,
    name: String,
    slug: String,
    app_id: String,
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

struct FunctionRun {
    status: Option<FunctionRunStatus>,
    output: Option<String>,
}

#[Object]
impl FunctionRun {
    async fn status(&self) -> Option<FunctionRunStatus> {
        self.status
    }

    async fn output(&self) -> Option<&str> {
        self.output.as_deref()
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

fn app_from_row(row: SqliteRow) -> async_graphql::Result<App> {
    Ok(App {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
    })
}

fn function_from_row(row: SqliteRow) -> async_graphql::Result<Function> {
    Ok(Function {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        slug: row.try_get("slug")?,
        app_id: row.try_get("app_id")?,
    })
}

async fn load_app(db: &SqlitePool, id: &str) -> async_graphql::Result<Option<App>> {
    sqlx::query("SELECT id, name FROM apps WHERE id = ? LIMIT 1")
        .bind(id)
        .fetch_optional(db)
        .await?
        .map(app_from_row)
        .transpose()
}

async fn load_functions(
    db: &SqlitePool,
    app_id: Option<&str>,
) -> async_graphql::Result<Vec<Function>> {
    let rows = match app_id {
        Some(app_id) => {
            sqlx::query(
                "SELECT f.id, f.name, f.slug, f.app_id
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
                "SELECT f.id, f.name, f.slug, f.app_id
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
    use super::{FunctionRunStatus, GraphSchema, function_run_status, schema};
    use sqlx::sqlite::SqlitePoolOptions;
    use std::collections::BTreeMap;

    const GO_QUERY_SDL: &str = include_str!("../../../../pkg/coreapi/gql.query.graphql");
    const GO_SCHEMA_SDL: &str = include_str!("../../../../pkg/coreapi/gql.schema.graphql");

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

    #[tokio::test]
    async fn app_and_function_sdl_matches_the_go_slice() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let schema = schema(db);
        let actual = schema.sdl();
        let go = format!("{GO_QUERY_SDL}\n{GO_SCHEMA_SDL}");

        for (kind, name, implemented) in [
            (
                "type",
                "Query",
                &["apps", "app", "functions", "functionBySlug", "functionRun"][..],
            ),
            (
                "type",
                "App",
                &["id", "externalID", "name", "functions"][..],
            ),
            (
                "type",
                "Function",
                &["id", "name", "slug", "appID", "app"][..],
            ),
            ("enum", "AppMethod", &["SERVE", "CONNECT", "API"][..]),
            ("input", "AppsFilterV1", &["method"][..]),
            (
                "input",
                "FunctionQuery",
                &["workspaceId", "functionSlug"][..],
            ),
            ("type", "FunctionRun", &["status", "output"][..]),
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
        let deep = schema
            .execute(
                "{ apps { functions { app { functions { app { functions { app { functions { id } } } } } } } }",
            )
            .await;
        assert!(!deep.errors.is_empty());

        let aliases = (0..257)
            .map(|index| format!("f{index}: functions {{ id }}"))
            .collect::<Vec<_>>()
            .join(" ");
        let complex = schema.execute(format!("{{ {aliases} }}")).await;
        assert!(!complex.errors.is_empty());
    }

    fn fields(sdl: &str, kind: &str, name: &str) -> BTreeMap<String, String> {
        let marker = format!("{kind} {name} {{");
        let start = sdl
            .find(&marker)
            .unwrap_or_else(|| panic!("missing {marker} in SDL:\n{sdl}"));
        let open = sdl[start..].find('{').unwrap() + start;
        let close = sdl[open..].find('}').unwrap() + open;
        sdl[open + 1..close]
            .lines()
            .filter_map(|line| {
                let line = line.split('#').next()?.trim();
                if line.is_empty() {
                    return None;
                }
                if kind == "enum" {
                    return Some((line.to_owned(), String::new()));
                }
                let (field, signature) = line.split_once(':')?;
                let field = field.trim().split('(').next()?.trim();
                Some((field.to_owned(), signature.trim().to_owned()))
            })
            .collect()
    }
}
