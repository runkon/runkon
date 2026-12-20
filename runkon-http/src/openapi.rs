//! The OpenAPI description of the routes, made from the table that the router is made from.
//!
//! `info.version` is the crate's version: while runkon is alpha, the API changes with it.
//! The paths are those of the router, so a host that nests the router nests the description
//! under the same prefix with [`OpenApi::nest`]. How callers log in is the host's, so it adds
//! its own security scheme. Each error response lists its codes as examples.

use std::borrow::Cow;
use std::collections::BTreeMap;

use axum::http::header::WWW_AUTHENTICATE;
use axum::http::StatusCode;
use runkon_ops::RefusalCode;
use serde_json::json;
use utoipa::openapi::content::ContentBuilder;
use utoipa::openapi::example::ExampleBuilder;
use utoipa::openapi::header::HeaderBuilder;
use utoipa::openapi::path::{HttpMethod, OperationBuilder, ParameterBuilder, ParameterIn};
use utoipa::openapi::request_body::RequestBodyBuilder;
use utoipa::openapi::response::{Response, ResponseBuilder};
use utoipa::openapi::schema::{ComponentsBuilder, Object, Schema, Type};
use utoipa::openapi::{InfoBuilder, OpenApi, OpenApiBuilder, Paths, Ref, RefOr, Required};
use utoipa::ToSchema;

use crate::error::{refusal_status, ApiCode, ErrorBody};
use crate::routes::{mounted, Route, Verb};

/// The description of [`read_only`](crate::read_only)'s routes.
pub fn read_only() -> OpenApi {
    describe(false)
}

/// The description of [`with_changes`](crate::with_changes)'s routes.
pub fn with_changes() -> OpenApi {
    describe(true)
}

/// What the description says of a route that the route itself doesn't.
pub(crate) struct Docs {
    pub(crate) summary: &'static str,
    /// The body it takes, if any.
    pub(crate) request: Option<SchemaOf>,
    pub(crate) success: Success,
    /// The refusals of its operation.
    pub(crate) refusals: &'static [RefusalCode],
}

/// The body of a 200.
pub(crate) enum Success {
    Json(SchemaOf),
    /// Server-sent events, each with this as its `data`.
    Events(SchemaOf),
}

impl Success {
    fn schema(&self) -> &SchemaOf {
        match self {
            Self::Json(schema) | Self::Events(schema) => schema,
        }
    }

    fn response(&self) -> Response {
        let (description, media) = match self {
            Self::Json(_) => ("Done", "application/json"),
            Self::Events(_) => (EVENTS, "text/event-stream"),
        };
        let content = ContentBuilder::new()
            .schema(Some(self.schema().reference()))
            .build();
        ResponseBuilder::new()
            .description(description)
            .content(media, content)
            .build()
    }
}

/// OpenAPI can't say that a body is a stream of messages, so the text does.
const EVENTS: &str = "A stream of server-sent events that stays open. Each `changed` event has \
    this schema as the JSON in its `data`, and names the topics to fetch again. The first one, \
    and one to a client that fell behind, names every topic. Lines that start with a colon are \
    comments that keep the connection open.";

type Schemas = Vec<(String, RefOr<Schema>)>;

/// A type with a schema, as a value.
pub(crate) struct SchemaOf {
    name: fn() -> Cow<'static, str>,
    collect: fn(&mut Schemas),
}

impl SchemaOf {
    pub(crate) const fn of<T: ToSchema>() -> Self {
        Self {
            name: T::name,
            collect: collect::<T>,
        }
    }

    fn reference(&self) -> Ref {
        Ref::from_schema_name((self.name)())
    }
}

/// The schema of `T` and of every type in it.
fn collect<T: ToSchema>(schemas: &mut Schemas) {
    schemas.push((T::name().into_owned(), T::schema()));
    T::schemas(schemas);
}

fn describe(with_changes: bool) -> OpenApi {
    let error = SchemaOf::of::<ErrorBody>();
    let mut schemas = Schemas::new();
    (error.collect)(&mut schemas);
    let mut paths = Paths::new();
    for route in mounted(with_changes) {
        (route.docs.success.schema().collect)(&mut schemas);
        if let Some(request) = &route.docs.request {
            (request.collect)(&mut schemas);
        }
        let method = match route.method {
            Verb::Get => HttpMethod::Get,
            Verb::Put => HttpMethod::Put,
            Verb::Delete => HttpMethod::Delete,
        };
        paths.add_path_operation(route.path, vec![method], operation(route, with_changes));
    }
    OpenApiBuilder::new()
        .info(
            InfoBuilder::new()
                .title("runkon")
                .description(Some("See and control runkon's pools, with live updates."))
                .version(env!("CARGO_PKG_VERSION")),
        )
        .paths(paths)
        .components(Some(
            ComponentsBuilder::new().schemas_from_iter(schemas).build(),
        ))
        .build()
}

fn operation(route: &Route, with_authorizer: bool) -> OperationBuilder {
    let docs = &route.docs;
    let mut operation = OperationBuilder::new()
        .operation_id(Some(route.operation.as_str()))
        .summary(Some(docs.summary))
        .response("200", docs.success.response());
    for name in parameters(route.path) {
        operation = operation.parameter(
            ParameterBuilder::new()
                .name(name)
                .parameter_in(ParameterIn::Path)
                .required(Required::True)
                .description(match name {
                    "pool" => Some("The id of a pool or pattern, as `id` in a pool gives it"),
                    _ => None,
                })
                .schema(Some(Object::with_type(Type::String))),
        );
    }
    if let Some(request) = &docs.request {
        let content = ContentBuilder::new()
            .schema(Some(request.reference()))
            .build();
        operation = operation.request_body(Some(
            RequestBodyBuilder::new()
                .content("application/json", content)
                .required(Some(Required::True))
                .build(),
        ));
    }
    for (status, codes) in errors(route, with_authorizer) {
        operation = operation.response(status.as_str(), error_response(status, &codes));
    }
    operation
}

/// The names between `{` and `}` in `path`.
fn parameters(path: &str) -> impl Iterator<Item = &str> {
    path.split('/')
        .filter_map(|part| part.strip_prefix('{')?.strip_suffix('}'))
}

/// The errors `route` can answer with: each code with a message, by status.
fn errors(
    route: &Route,
    with_authorizer: bool,
) -> BTreeMap<StatusCode, Vec<(&'static str, &'static str)>> {
    let mut codes = vec![ApiCode::ForeignHost];
    // A stream has begun before the store is read, and a failure doesn't end it.
    if matches!(route.docs.success, Success::Json(_)) {
        codes.push(ApiCode::Failed);
    }
    if !route.operation.is_read() {
        codes.push(ApiCode::ForeignOrigin);
    }
    if with_authorizer {
        codes.extend([ApiCode::Unauthenticated, ApiCode::Forbidden]);
    }
    if route.docs.request.is_some() {
        codes.extend([
            ApiCode::MalformedBody,
            ApiCode::BodyTooLarge,
            ApiCode::UnsupportedMediaType,
            ApiCode::InvalidBody,
        ]);
    }
    let own = codes
        .into_iter()
        .map(|code| (code.status(), (code.as_str(), code.message())));
    let refusals = route.docs.refusals.iter().map(|code| {
        let example = (code.as_str(), "what is wrong, for a person");
        (refusal_status(code.kind()), example)
    });
    let mut errors = BTreeMap::<_, Vec<_>>::new();
    for (status, example) in own.chain(refusals) {
        errors.entry(status).or_default().push(example);
    }
    errors
}

fn error_response(status: StatusCode, codes: &[(&'static str, &'static str)]) -> Response {
    let examples = codes.iter().map(|(code, message)| {
        let body = json!({ "code": code, "message": message, "ids": [] });
        (*code, ExampleBuilder::new().value(Some(body)).build())
    });
    let content = ContentBuilder::new()
        .schema(Some(SchemaOf::of::<ErrorBody>().reference()))
        .examples_from_iter(examples)
        .build();
    let mut response = ResponseBuilder::new()
        .description(status.canonical_reason().unwrap_or("Error"))
        .content("application/json", content);
    if status == StatusCode::UNAUTHORIZED {
        let challenge = HeaderBuilder::new()
            .description(Some("How to log in"))
            .build();
        response = response.header(WWW_AUTHENTICATE.as_str(), challenge);
    }
    response.build()
}
