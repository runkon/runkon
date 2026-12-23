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
use runkon_ops::{
    Added, BeingFixedCleared, ItemChanged, ItemView, NeedsPerson, QueueView, RefusalCode, Removed,
    RunResumed,
};
use runkon_queue::Placement;
use serde_json::json;
use utoipa::openapi::content::ContentBuilder;
use utoipa::openapi::example::ExampleBuilder;
use utoipa::openapi::header::HeaderBuilder;
use utoipa::openapi::path::{HttpMethod, OperationBuilder, ParameterBuilder, ParameterIn};
use utoipa::openapi::request_body::RequestBodyBuilder;
use utoipa::openapi::response::{Response, ResponseBuilder};
use utoipa::openapi::schema::{
    ArrayBuilder, ComponentsBuilder, Object, ObjectBuilder, Schema, Type,
};
use utoipa::openapi::{InfoBuilder, OpenApi, OpenApiBuilder, Paths, Ref, RefOr, Required};
use utoipa::{PartialSchema, ToSchema};

use crate::error::{refusal_status, ApiCode, ErrorBody};
use crate::routes::{mounted, Route, Verb};
use crate::Ops;

/// The description of the routes [`read_only`](crate::read_only) makes from `ops`: the
/// queue's are there when `ops` has a queue, with the host's item detail.
pub fn read_only(ops: &Ops) -> OpenApi {
    describe(ops, false)
}

/// The description of the routes [`with_changes`](crate::with_changes) makes from `ops`.
pub fn with_changes(ops: &Ops) -> OpenApi {
    describe(ops, true)
}

/// What the description says of a route that the route itself doesn't.
pub(crate) struct Docs {
    pub(crate) summary: &'static str,
    /// The body it takes, if any.
    pub(crate) request: Option<Body>,
    pub(crate) success: Success,
    /// The refusals of its operation.
    pub(crate) refusals: &'static [RefusalCode],
    /// The parameters of its query string.
    pub(crate) query: &'static [QueryDocs],
}

/// A parameter of a query string, whose value is one of `values`, or any text when there
/// are none. An empty `default` is none.
pub(crate) struct QueryDocs {
    pub(crate) name: &'static str,
    pub(crate) description: &'static str,
    pub(crate) values: &'static [&'static str],
    pub(crate) default: &'static str,
}

/// The body of a request.
pub(crate) enum Body {
    Json(SchemaOf),
    /// The items to add, each the host's add request.
    AddItems,
}

impl Body {
    /// The schema, which for the items to add comes from `ops`.
    fn schema<'a>(&'a self, ops: &'a Ops) -> Option<&'a SchemaOf> {
        match self {
            Self::Json(schema) => Some(schema),
            Self::AddItems => ops.queue.as_ref().map(|queue| &queue.schemas.add_items),
        }
    }
}

/// The body of a 200.
pub(crate) enum Success {
    Json(SchemaOf),
    /// Server-sent events, each with this as its `data`.
    Events(SchemaOf),
    /// The queue's view, whose items have the host's detail.
    QueueView,
    /// An item's view, with the host's detail.
    ItemView,
    /// The items added, with the host's detail.
    Added,
    /// The items removed, with the host's detail.
    Removed,
    /// An item changed, with the host's detail.
    ItemChanged,
    /// An item whose being-fixed mark was cleared, with the host's detail.
    BeingFixedCleared,
    /// What needs a person, whose parked items have the host's detail.
    NeedsPerson,
    /// What a resume did: a queue item changed, with the host's detail, or the run.
    RunResumed,
}

/// Results with an item, for operations mounted without a queue: the run routes'. Their
/// items have no detail of a host's then, as there are none.
static ITEM_CHANGED_WITHOUT_QUEUE: SchemaOf = SchemaOf::of::<ItemChanged<serde_json::Value>>();
static NEEDS_PERSON_WITHOUT_QUEUE: SchemaOf = SchemaOf::of::<NeedsPerson<serde_json::Value>>();
static RUN_RESUMED_WITHOUT_QUEUE: SchemaOf = SchemaOf::of::<RunResumed<serde_json::Value>>();

impl Success {
    /// The schema, which for the queue's views comes from `ops`.
    fn schema<'a>(&'a self, ops: &'a Ops) -> Option<&'a SchemaOf> {
        let queue = ops.queue.as_ref().map(|queue| &queue.schemas);
        match self {
            Self::Json(schema) | Self::Events(schema) => Some(schema),
            Self::QueueView => queue.map(|schemas| &schemas.queue),
            Self::ItemView => queue.map(|schemas| &schemas.item),
            Self::Added => queue.map(|schemas| &schemas.added),
            Self::Removed => queue.map(|schemas| &schemas.removed),
            Self::ItemChanged => {
                Some(queue.map_or(&ITEM_CHANGED_WITHOUT_QUEUE, |schemas| &schemas.item_changed))
            }
            Self::BeingFixedCleared => queue.map(|schemas| &schemas.being_fixed_cleared),
            Self::NeedsPerson => {
                Some(queue.map_or(&NEEDS_PERSON_WITHOUT_QUEUE, |schemas| &schemas.needs_person))
            }
            Self::RunResumed => {
                Some(queue.map_or(&RUN_RESUMED_WITHOUT_QUEUE, |schemas| &schemas.run_resumed))
            }
        }
    }

    fn response(&self, schema: &SchemaOf) -> Response {
        let (description, media) = match self {
            Self::Events(_) => (EVENTS, "text/event-stream"),
            Self::Json(_)
            | Self::QueueView
            | Self::ItemView
            | Self::Added
            | Self::Removed
            | Self::ItemChanged
            | Self::BeingFixedCleared
            | Self::NeedsPerson
            | Self::RunResumed => ("Done", "application/json"),
        };
        let content = ContentBuilder::new()
            .schema(Some(schema.reference()))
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
#[derive(Clone, Copy)]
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

/// The schemas of the queue's views and results, with the host's item detail, and of the
/// items to add, with the host's add request, which [`Ops::with_queue`](crate::Ops::with_queue)
/// keeps.
#[derive(Clone, Copy)]
pub(crate) struct QueueSchemas {
    queue: SchemaOf,
    item: SchemaOf,
    added: SchemaOf,
    removed: SchemaOf,
    item_changed: SchemaOf,
    being_fixed_cleared: SchemaOf,
    needs_person: SchemaOf,
    run_resumed: SchemaOf,
    add_items: SchemaOf,
}

impl QueueSchemas {
    /// With `D` the host's item detail and `R` its add request.
    pub(crate) fn of<D: ToSchema, R: ToSchema>() -> Self {
        Self {
            queue: SchemaOf::of::<QueueView<D>>(),
            item: SchemaOf::of::<ItemView<D>>(),
            added: SchemaOf::of::<Added<D>>(),
            removed: SchemaOf::of::<Removed<D>>(),
            item_changed: SchemaOf::of::<ItemChanged<D>>(),
            being_fixed_cleared: SchemaOf::of::<BeingFixedCleared<D>>(),
            needs_person: SchemaOf::of::<NeedsPerson<D>>(),
            run_resumed: SchemaOf::of::<RunResumed<D>>(),
            add_items: SchemaOf::of::<AddItemsOf<R>>(),
        }
    }
}

/// The schema of [`AddItems`](crate::AddItems), whose items are the host's add request `R`.
// Only its type is used, for the schema.
#[allow(dead_code)]
struct AddItemsOf<R>(std::marker::PhantomData<R>);

impl<R: ToSchema> PartialSchema for AddItemsOf<R> {
    fn schema() -> RefOr<Schema> {
        let items = ArrayBuilder::new().items(Ref::from_schema_name(R::name()));
        let place: RefOr<Schema> = RefOr::Ref(Ref::from_schema_name(Placement::name()));
        ObjectBuilder::new()
            .schema_type(Type::Object)
            .description(Some(
                "The items to add, each one of the host's add requests, and where they go: \
                 by default behind every item.",
            ))
            .property("items", items)
            .required("items")
            .property("place", place)
            .into()
    }
}

impl<R: ToSchema> ToSchema for AddItemsOf<R> {
    fn name() -> Cow<'static, str> {
        Cow::Borrowed("AddItems")
    }

    fn schemas(schemas: &mut Schemas) {
        collect::<R>(schemas);
        collect::<Placement>(schemas);
    }
}

fn describe(ops: &Ops, with_changes: bool) -> OpenApi {
    let error = SchemaOf::of::<ErrorBody>();
    let mut schemas = Schemas::new();
    (error.collect)(&mut schemas);
    let mut paths = Paths::new();
    for route in mounted(with_changes, ops.queue.is_some(), ops.runs.is_some()) {
        // Every route mounted has its schema: the queue's are mounted with a queue only.
        let Some(success) = route.docs.success.schema(ops) else {
            continue;
        };
        (success.collect)(&mut schemas);
        let request = route
            .docs
            .request
            .as_ref()
            .and_then(|body| body.schema(ops));
        if let Some(request) = request {
            (request.collect)(&mut schemas);
        }
        let method = match route.method {
            Verb::Get => HttpMethod::Get,
            Verb::Post => HttpMethod::Post,
            Verb::Put => HttpMethod::Put,
            Verb::Delete => HttpMethod::Delete,
        };
        let operation = operation(route, success, request, with_changes);
        paths.add_path_operation(route.path, vec![method], operation);
    }
    OpenApiBuilder::new()
        .info(
            InfoBuilder::new()
                .title("runkon")
                .description(Some(
                    "See and control runkon's pools, queue and runs, with live updates.",
                ))
                .version(env!("CARGO_PKG_VERSION")),
        )
        .paths(paths)
        .components(Some(
            ComponentsBuilder::new().schemas_from_iter(schemas).build(),
        ))
        .build()
}

fn operation(
    route: &Route,
    success: &SchemaOf,
    request: Option<&SchemaOf>,
    with_authorizer: bool,
) -> OperationBuilder {
    let docs = &route.docs;
    let mut operation = OperationBuilder::new()
        .operation_id(Some(route.operation.as_str()))
        .summary(Some(docs.summary))
        .response("200", docs.success.response(success));
    for name in parameters(route.path) {
        operation = operation.parameter(
            ParameterBuilder::new()
                .name(name)
                .parameter_in(ParameterIn::Path)
                .required(Required::True)
                .description(match name {
                    "pool" => Some("The id of a pool or pattern, as `id` in a pool gives it"),
                    "item" => Some("The id of a queue item, as `id` in an item gives it"),
                    "run" => Some("The id of a workflow run, as `id` in a run gives it"),
                    "step" => Some("The id of a gate's step row, as `step_id` in a gate gives it"),
                    _ => None,
                })
                .schema(Some(Object::with_type(Type::String))),
        );
    }
    for query in docs.query {
        let mut values = ObjectBuilder::new().schema_type(Type::String);
        if !query.values.is_empty() {
            values = values.enum_values(Some(query.values.iter().copied()));
        }
        if !query.default.is_empty() {
            values = values.default(Some(json!(query.default)));
        }
        operation = operation.parameter(
            ParameterBuilder::new()
                .name(query.name)
                .parameter_in(ParameterIn::Query)
                .required(Required::False)
                .description(Some(query.description))
                .schema(Some(values)),
        );
    }
    if let Some(request) = request {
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
    if !matches!(route.docs.success, Success::Events(_)) {
        codes.push(ApiCode::Failed);
    }
    if !route.operation.is_read() {
        codes.push(ApiCode::ForeignOrigin);
    }
    if with_authorizer {
        codes.extend([ApiCode::Unauthenticated, ApiCode::Forbidden]);
    }
    if !route.docs.query.is_empty() {
        codes.push(ApiCode::InvalidQuery);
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
