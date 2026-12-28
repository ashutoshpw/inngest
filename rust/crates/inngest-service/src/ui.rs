use axum::{
    body::Body,
    extract::Request,
    http::{Method, StatusCode, Uri, header},
    response::{IntoResponse, Redirect, Response},
};
use percent_encoding::percent_decode_str;

#[cfg(test)]
use axum::body::to_bytes;

include!(concat!(env!("OUT_DIR"), "/ui_assets.rs"));

pub(crate) async fn fallback(request: Request) -> Response {
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        return StatusCode::NOT_FOUND.into_response();
    }

    let uri = request.uri();
    let Some(path) = decoded_path(uri) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if path.is_empty() {
        return serve_shell(request.method());
    }

    if let Some((_, bytes)) = UI_ASSETS.iter().find(|(asset, _)| *asset == path) {
        return serve_asset(&path, bytes, request.method(), false);
    }

    if uri.path().ends_with('/') && uri.path() != "/" {
        let trimmed = uri.path().trim_end_matches('/');
        let mut location = if trimmed.is_empty() {
            "/".to_owned()
        } else {
            trimmed.to_owned()
        };
        if let Some(query) = uri.query() {
            location.push('?');
            location.push_str(query);
        }
        return Redirect::to(&location).into_response();
    }

    let basename = path.rsplit('/').next().unwrap_or(&path);
    if basename.contains('.') {
        return StatusCode::NOT_FOUND.into_response();
    }
    serve_shell(request.method())
}

fn decoded_path(uri: &Uri) -> Option<String> {
    let decoded = percent_decode_str(uri.path()).decode_utf8().ok()?;
    let path = decoded.trim_start_matches('/');
    if path.contains('\\') || path.contains('\0') {
        return None;
    }
    if path
        .split('/')
        .any(|component| component == "." || component == "..")
    {
        return None;
    }
    Some(path.to_owned())
}

fn serve_shell(method: &Method) -> Response {
    let Some((_, shell)) = UI_ASSETS.iter().find(|(asset, _)| *asset == "_shell.html") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    serve_asset("_shell.html", shell, method, true)
}

fn serve_asset(path: &str, bytes: &[u8], method: &Method, shell: bool) -> Response {
    let mut response = if method == Method::HEAD {
        Response::new(Body::empty())
    } else {
        Response::new(Body::from(bytes.to_vec()))
    };
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        bytes
            .len()
            .to_string()
            .parse()
            .expect("a decimal content length is a valid header value"),
    );
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(content_type(path)),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(if shell {
            "no-cache, no-store, must-revalidate"
        } else if path.starts_with("assets/") {
            "public, max-age=31536000, immutable"
        } else {
            "public, max-age=0, must-revalidate"
        }),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

fn content_type(path: &str) -> &'static str {
    match path.rsplit_once('.').map(|(_, extension)| extension) {
        Some("css") => "text/css; charset=utf-8",
        Some("html") => "text/html; charset=utf-8",
        Some("js") | Some("mjs") => "application/javascript; charset=utf-8",
        Some("json") | Some("map") => "application/json; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("ico") => "image/x-icon",
        Some("woff") => "font/woff",
        Some("woff2") => "font/woff2",
        Some("ttf") => "font/ttf",
        Some("wasm") => "application/wasm",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

use axum::http::HeaderValue;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn built_ui_serves_assets_shell_and_safe_missing_paths() {
        if UI_ASSETS.is_empty() {
            // Ordinary Rust source checks do not require the frontend toolchain.
            // CI and package builds build the UI first.
            return;
        }
        let Some((asset_path, asset_bytes)) = UI_ASSETS
            .iter()
            .find(|(path, _)| path.starts_with("assets/") && path.ends_with(".js"))
        else {
            panic!("a built UI must include a JavaScript asset");
        };

        let shell = fallback(Request::builder().uri("/").body(Body::empty()).unwrap()).await;
        assert_eq!(shell.status(), StatusCode::OK);
        assert_eq!(
            shell.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-cache, no-store, must-revalidate"
        );
        let shell_body = to_bytes(shell.into_body(), usize::MAX).await.unwrap();
        assert!(shell_body.windows(5).any(|window| window == b"<html"));

        let asset = fallback(
            Request::builder()
                .uri(format!("/{asset_path}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(asset.status(), StatusCode::OK);
        assert_eq!(
            asset.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=31536000, immutable"
        );
        assert_eq!(
            to_bytes(asset.into_body(), usize::MAX)
                .await
                .unwrap()
                .as_ref(),
            *asset_bytes
        );

        let head = fallback(
            Request::builder()
                .method(Method::HEAD)
                .uri(format!("/{asset_path}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(
            head.headers().get(header::CONTENT_LENGTH).unwrap(),
            asset_bytes.len().to_string().as_str()
        );
        assert!(
            to_bytes(head.into_body(), usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );

        let spa = fallback(
            Request::builder()
                .uri("/runs/01ARZ3NDEKTSV4RRFFQ69G5FAV")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(spa.status(), StatusCode::OK);

        let missing_asset = fallback(
            Request::builder()
                .uri("/assets/not-built.js")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(missing_asset.status(), StatusCode::NOT_FOUND);

        let traversal = fallback(
            Request::builder()
                .uri("/%2e%2e/secret.js")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(traversal.status(), StatusCode::NOT_FOUND);
    }
}
