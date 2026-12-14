use axum::{
    Router,
    extract::Path,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
#[derive(rust_embed::RustEmbed)]
#[folder = "web/dist/"]
struct Assets;
async fn index() -> Response {
    asset("index.html")
}
async fn file(Path(path): Path<String>) -> Response {
    asset(&path)
}
fn asset(path: &str) -> Response {
    match Assets::get(path) {
        Some(file) => {
            let mime = mime_guess::from_path(path).first_or_octet_stream();
            ([(header::CONTENT_TYPE,mime.as_ref()),(header::CACHE_CONTROL,if path=="index.html"{"no-store"}else{"public, max-age=3600"}),(header::X_CONTENT_TYPE_OPTIONS,"nosniff"),(header::CONTENT_SECURITY_POLICY,"default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'")],file.data.into_owned()).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
pub fn router() -> Router<crate::api::AppState> {
    Router::new().route("/",get(index)).route("/admin",get(index)).route("/assets/{*path}",get(|Path(path):Path<String>|async move{file(Path(format!("assets/{path}"))).await}))
}
