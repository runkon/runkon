//! The schemas of runkon-runtimes' types have the shapes a generated client needs
//! (`utoipa` feature).

use std::path::Path;

use runkon_runtimes::run::{RunHandle, RunStatus};
use runkon_test_support::openapi::{assert_lint_clean, assert_lists_every_type};
use serde_json::Value;
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(components(schemas(RunHandle, RunStatus)))]
struct Api;

fn api() -> Value {
    serde_json::to_value(Api::openapi()).unwrap()
}

#[test]
fn the_schemas_have_the_shapes_a_generated_client_needs() {
    assert_lint_clean(&api());
}

#[test]
fn the_description_has_every_type_with_a_schema() {
    assert_lists_every_type(&api(), &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
}
