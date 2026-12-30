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
    let uri = request.uri();
    let Some(path) = decoded_path(uri) else {
        return crate::server::not_found_response();
    };
    if path.is_empty() {
        return serve_shell(request.method());
    }

    let registered_static_path = is_registered_static_path(&path);
    if registered_static_path && request.method() != Method::GET {
        return method_not_allowed();
    }
    if UI_ASSETS.is_empty() {
        return crate::server::not_found_response();
    }

    if let Some((_, bytes)) = UI_ASSETS.iter().find(|(asset, _)| *asset == path) {
        return serve_asset(&path, bytes, request.method(), false);
    }
    if registered_static_path {
        return crate::server::not_found_response();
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

    serve_shell(request.method())
}

fn is_registered_static_path(path: &str) -> bool {
    if path.starts_with("images/") || path.starts_with("assets/") {
        return true;
    }
    if path.contains('/') {
        return false;
    }

    [".txt", ".svg", ".jpg", ".png"].iter().any(|extension| {
        path.strip_suffix(extension)
            .is_some_and(|filename| !filename.is_empty())
    })
}

fn method_not_allowed() -> Response {
    let mut response = StatusCode::METHOD_NOT_ALLOWED.into_response();
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("GET"));
    response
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
        return crate::server::not_found_response();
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

    #[test]
    fn registered_static_paths_match_go_patterns_and_prefix_boundaries() {
        for path in [
            "assets/missing.js",
            "assets/missing",
            "images/missing.png",
            "images/missing",
            "missing.txt",
            "missing.svg",
            "missing.jpg",
            "missing.png",
        ] {
            assert!(is_registered_static_path(path), "{path}");
        }
        for path in [
            "assetsx/missing.js",
            "imagesx/missing.png",
            "asset/missing.js",
            "nested/missing.svg",
            "missing.js",
            "missing.svg/nested",
        ] {
            assert!(!is_registered_static_path(path), "{path}");
        }
    }

    #[tokio::test]
    async fn registered_static_paths_are_get_only_and_missing_assets_stay_404() {
        for path in [
            "/assets/__missing_static_route__",
            "/images/__missing_static_route__",
            "/__missing_static_route__.txt",
            "/__missing_static_route__.svg",
            "/__missing_static_route__.jpg",
            "/__missing_static_route__.png",
        ] {
            for method in [Method::HEAD, Method::POST] {
                let response = fallback(
                    Request::builder()
                        .method(method.clone())
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
                assert_eq!(
                    response.status(),
                    StatusCode::METHOD_NOT_ALLOWED,
                    "{method} {path}"
                );
                assert_eq!(
                    response.headers().get(header::ALLOW).unwrap(),
                    "GET",
                    "{method} {path}"
                );
            }
            let response =
                fallback(Request::builder().uri(path).body(Body::empty()).unwrap()).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "GET {path}");
        }
    }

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
        assert_eq!(head.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(head.headers().get(header::ALLOW).unwrap(), "GET");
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

        let post_fallback = fallback(
            Request::builder()
                .method(Method::POST)
                .uri("/fn/no-such")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(post_fallback.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(post_fallback.into_body(), usize::MAX)
                .await
                .unwrap()
                .as_ref(),
            shell_body.as_ref()
        );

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
