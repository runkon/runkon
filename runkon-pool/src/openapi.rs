//! The shaping every runkon crate gives its `utoipa` schemas (#505). Hidden: not part of the
//! crate's API, and it may change in any release.
//!
//! utoipa's derive writes a tagged enum as a `oneOf` of inline objects without a
//! `discriminator`, and an `Option` of a named type as a `oneOf` with a `null` branch. A
//! client generator then invents names for the branches, and some drop such fields.
//! [`normalize`] turns a derived schema into the shapes runkon's descriptions use:
//!
//! - a tagged enum is a `oneOf` of `$ref`s to the named variant schemas `{Enum}{Variant}`,
//!   with a `discriminator` on the tag and a `mapping` from each tag value to its variant;
//! - an externally tagged enum names each variant that is an object with one required field
//!   `{Enum}{Field}`; plain text variants stay inline;
//! - an `Option` of a named type is `anyOf [$ref, null]`, or a plain `$ref` outside
//!   `required` when the field is left out of the JSON instead of written as `null`.
//!
//! [`__schema_twin!`](crate::__schema_twin) applies it to a type without changing the type:
//! the definition is written once, inside the macro.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use utoipa::openapi::schema::{
    AdditionalProperties, AnyOf, ArrayItems, Discriminator, Object, OneOf, Schema, SchemaType, Type,
};
use utoipa::openapi::{Ref, RefOr};

/// The named schemas a type registers in [`utoipa::ToSchema::schemas`].
pub type Schemas = Vec<(String, RefOr<Schema>)>;

/// The schema `schema`, derived for the type `name`, in runkon's shapes, and the variant
/// schemas it now refers to. `omitted` names the fields that are left out of the JSON when
/// they are `None` (`skip_serializing_if`): they become a plain `$ref` outside `required`,
/// where the others become `anyOf [$ref, null]`. `marks` are `("required", field)` for a
/// field that is written as `null` and so is `required` although it is an `Option`, and
/// `("deprecated", field)` for a field the description marks deprecated.
pub fn normalize(
    name: &str,
    schema: RefOr<Schema>,
    omitted: &[&str],
    marks: &[(&str, &str)],
) -> (RefOr<Schema>, Schemas) {
    let mut schema = schema;
    let mut variants = Schemas::new();
    match &mut schema {
        RefOr::T(Schema::OneOf(one)) => {
            name_variants(name, one, omitted, &mut variants);
        }
        other => shape(other, omitted),
    }
    if !marks.is_empty() {
        mark(&mut schema, marks);
        for (_, variant) in &mut variants {
            mark(variant, marks);
        }
    }
    (schema, variants)
}

/// Applies `marks` to every object in `schema` that has the field.
fn mark(schema: &mut RefOr<Schema>, marks: &[(&str, &str)]) {
    let RefOr::T(inner) = schema else {
        return;
    };
    match inner {
        Schema::Object(object) => {
            for (how, field) in marks {
                let Some(property) = object.properties.get_mut(*field) else {
                    continue;
                };
                match *how {
                    "required" => {
                        if !object.required.iter().any(|name| name == field) {
                            object.required.push((*field).to_owned());
                        }
                    }
                    "deprecated" => {
                        if let RefOr::T(Schema::Object(property)) = property {
                            property.deprecated = Some(utoipa::openapi::Deprecated::True);
                        }
                    }
                    other => panic!("unknown mark {other}"),
                }
            }
        }
        Schema::AllOf(all) => all.items.iter_mut().for_each(|s| mark(s, marks)),
        Schema::OneOf(one) => one.items.iter_mut().for_each(|s| mark(s, marks)),
        _ => {}
    }
}

/// `schema` or `null`, as `anyOf`: the shape of an `Option` that is written as `null`.
pub fn nullable(schema: RefOr<Schema>) -> RefOr<Schema> {
    let mut any = AnyOf::new();
    any.items = vec![schema, null()];
    RefOr::T(Schema::AnyOf(any))
}

/// `text` in PascalCase: each run of letters and digits starts with a capital, and the
/// characters between them (`_`, `.`, `-`) are dropped. `queue.item_added` is
/// `QueueItemAdded`.
pub fn pascal(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut upper = true;
    for c in text.chars() {
        if c.is_alphanumeric() {
            if upper {
                out.extend(c.to_uppercase());
            } else {
                out.push(c);
            }
            upper = false;
        } else {
            upper = true;
        }
    }
    out
}

thread_local! {
    /// The types whose schemas are being collected, so a type that refers to itself
    /// (`ParkReason`'s `other_reason`) collects them once.
    static COLLECTING: RefCell<BTreeSet<String>> = const { RefCell::new(BTreeSet::new()) };
}

/// [`utoipa::ToSchema::schemas`] of a type made by `__schema_twin!`: its variant schemas,
/// then the schemas its fields refer to (`references`), each once even when the type
/// refers to itself.
pub fn collect(
    name: &str,
    schemas: &mut Schemas,
    variants: impl FnOnce() -> Schemas,
    references: impl FnOnce(&mut Schemas),
) {
    let fresh = COLLECTING.with(|names| names.borrow_mut().insert(name.to_owned()));
    if !fresh {
        return;
    }
    schemas.extend(variants());
    references(schemas);
    COLLECTING.with(|names| names.borrow_mut().remove(name));
}

fn null() -> RefOr<Schema> {
    let mut object = Object::new();
    object.schema_type = SchemaType::Type(Type::Null);
    RefOr::T(Schema::Object(object))
}

fn is_null(schema: &RefOr<Schema>) -> bool {
    matches!(schema, RefOr::T(Schema::Object(o))
        if matches!(o.schema_type, SchemaType::Type(Type::Null)) && o.properties.is_empty())
}

/// Replaces each variant of the enum `one` that can be named with a `$ref` to it, and adds
/// the `discriminator` when the enum is tagged.
fn name_variants(name: &str, one: &mut OneOf, omitted: &[&str], variants: &mut Schemas) {
    let tag = common_tag(&one.items);
    let mut mapping = BTreeMap::new();
    for branch in &mut one.items {
        let named = match &tag {
            Some(tag) => tags(branch)
                .into_iter()
                .find(|(key, _)| key == tag)
                .map(|(_, value)| (pascal(&value), Some(value))),
            None => only_field(branch).map(|field| (pascal(&field), None)),
        };
        shape(branch, omitted);
        let Some((suffix, value)) = named else {
            continue;
        };
        let variant = format!("{name}{suffix}");
        let reference = Ref::from_schema_name(variant.clone());
        if let Some(value) = value {
            mapping.insert(value, reference.ref_location.clone());
        }
        let schema = std::mem::replace(branch, RefOr::Ref(reference));
        variants.push((variant, schema));
    }
    if let Some(tag) = tag {
        let mut discriminator = Discriminator::new(tag);
        discriminator.mapping = mapping;
        one.discriminator = Some(discriminator);
    }
}

/// The tag every branch has: a required property whose schema is one text value.
fn common_tag(branches: &[RefOr<Schema>]) -> Option<String> {
    let first = branches.first()?;
    let all = branches.iter().map(tags).collect::<Vec<_>>();
    tags(first)
        .into_iter()
        .map(|(key, _)| key)
        .find(|key| all.iter().all(|t| t.iter().any(|(k, _)| k == key)))
}

/// The properties of a variant that could be its tag, with their one value. A newtype
/// variant of a tagged enum is an `allOf` of its type and an object with the tag.
fn tags(branch: &RefOr<Schema>) -> Vec<(String, String)> {
    match branch {
        RefOr::T(Schema::Object(object)) => object_tags(object),
        RefOr::T(Schema::AllOf(all)) => all
            .items
            .iter()
            .flat_map(|item| match item {
                RefOr::T(Schema::Object(object)) => object_tags(object),
                _ => Vec::new(),
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn object_tags(object: &Object) -> Vec<(String, String)> {
    object
        .properties
        .iter()
        .filter(|(key, _)| object.required.contains(key))
        .filter_map(|(key, property)| match property {
            RefOr::T(Schema::Object(p))
                if matches!(p.schema_type, SchemaType::Type(Type::String)) =>
            {
                match p.enum_values.as_deref() {
                    Some([value]) => value.as_str().map(|v| (key.clone(), v.to_owned())),
                    _ => None,
                }
            }
            _ => None,
        })
        .collect()
}

/// The one field of a variant of an externally tagged enum that is an object: the
/// variant's name, required.
fn only_field(branch: &RefOr<Schema>) -> Option<String> {
    let RefOr::T(Schema::Object(object)) = branch else {
        return None;
    };
    let is_object = matches!(object.schema_type, SchemaType::Type(Type::Object));
    let (key, _) = object.properties.iter().next()?;
    (is_object && object.properties.len() == 1 && object.required == [key.clone()])
        .then(|| key.clone())
}

/// Rewrites every nullable `oneOf` in `schema` and below it.
fn shape(schema: &mut RefOr<Schema>, omitted: &[&str]) {
    any_of_null(schema);
    let RefOr::T(inner) = schema else {
        return;
    };
    match inner {
        Schema::Object(object) => {
            let mut left_out = Vec::new();
            for (key, property) in object.properties.iter_mut() {
                if omitted.contains(&key.as_str()) && without_null(property) {
                    left_out.push(key.clone());
                }
                shape(property, omitted);
            }
            object.required.retain(|key| !left_out.contains(key));
            if let Some(AdditionalProperties::RefOr(values)) =
                object.additional_properties.as_deref_mut()
            {
                shape(values, omitted);
            }
        }
        Schema::Array(array) => {
            if let ArrayItems::RefOrSchema(items) = &mut array.items {
                shape(items, omitted);
            }
        }
        Schema::AllOf(all) => all.items.iter_mut().for_each(|s| shape(s, omitted)),
        Schema::OneOf(one) => one.items.iter_mut().for_each(|s| shape(s, omitted)),
        Schema::AnyOf(any) => any.items.iter_mut().for_each(|s| shape(s, omitted)),
        _ => {}
    }
}

/// The branch of `oneOf [null, X]` (either order) that isn't `null`.
fn split_null(one: &mut OneOf) -> Option<RefOr<Schema>> {
    if one.items.len() != 2 || one.discriminator.is_some() {
        return None;
    }
    let null_at = one.items.iter().position(is_null)?;
    if is_null(&one.items[1 - null_at]) {
        return None;
    }
    Some(one.items.remove(1 - null_at))
}

/// `oneOf [null, X]` as `anyOf [X, null]`, with the description, default and examples on
/// the `anyOf`.
fn any_of_null(schema: &mut RefOr<Schema>) {
    let RefOr::T(Schema::OneOf(one)) = schema else {
        return;
    };
    let Some(mut other) = split_null(one) else {
        return;
    };
    let mut any = AnyOf::new();
    any.description = one
        .description
        .take()
        .or_else(|| take_ref_description(&mut other));
    any.default = one.default.take();
    any.example = one.example.take();
    any.examples = std::mem::take(&mut one.examples);
    any.items = vec![other, null()];
    *schema = RefOr::T(Schema::AnyOf(any));
}

/// `oneOf [null, X]` as `X`, for a field left out of the JSON when it is `None`. Whether it
/// was rewritten.
fn without_null(schema: &mut RefOr<Schema>) -> bool {
    let RefOr::T(Schema::OneOf(one)) = schema else {
        return false;
    };
    let Some(mut other) = split_null(one) else {
        return false;
    };
    if let Some(description) = one.description.take() {
        match &mut other {
            RefOr::Ref(reference) if reference.description.is_empty() => {
                reference.description = description;
            }
            RefOr::T(Schema::Object(object)) if object.description.is_none() => {
                object.description = Some(description);
            }
            _ => {}
        }
    }
    *schema = other;
    true
}

fn take_ref_description(schema: &mut RefOr<Schema>) -> Option<String> {
    match schema {
        RefOr::Ref(reference) if !reference.description.is_empty() => {
            Some(std::mem::take(&mut reference.description))
        }
        _ => None,
    }
}

/// The name of a type made by `__schema_twin!`.
pub fn name(name: &'static str) -> Cow<'static, str> {
    Cow::Borrowed(name)
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use serde_json::{json, Value};
    use utoipa::{PartialSchema, ToSchema};

    use super::*;

    fn json_of(schema: &RefOr<Schema>) -> Value {
        serde_json::to_value(schema).expect("a schema serializes")
    }

    fn named(variants: &Schemas) -> BTreeMap<String, Value> {
        variants
            .iter()
            .map(|(name, schema)| (name.clone(), json_of(schema)))
            .collect()
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
    struct Inner {
        a: String,
    }

    /// A shape. A client must accept a `kind` it doesn't know.
    #[derive(Serialize, Deserialize, ToSchema)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    #[allow(dead_code)]
    enum Tagged {
        /// One with fields.
        WithFields { id: String },
        /// One that wraps a type.
        Wraps(Inner),
        /// One with nothing.
        Bare,
    }

    #[derive(Serialize, Deserialize, ToSchema)]
    #[serde(rename_all = "snake_case")]
    #[allow(dead_code)]
    enum External {
        Item(Inner),
        BeforeUnstarted { at: u32 },
        Front,
    }

    #[derive(Serialize, Deserialize, ToSchema)]
    #[allow(dead_code)]
    struct Fields {
        /// Written as null.
        shown: Option<Inner>,
        /// Left out.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hidden: Option<Inner>,
        many: Vec<Option<Inner>>,
    }

    #[test]
    fn a_tagged_enum_refers_to_named_variants_with_a_discriminator() {
        let (schema, variants) = normalize("Tagged", Tagged::schema(), &[], &[]);
        let schema = json_of(&schema);
        assert_eq!(
            schema["oneOf"],
            json!([
                { "$ref": "#/components/schemas/TaggedWithFields" },
                { "$ref": "#/components/schemas/TaggedWraps" },
                { "$ref": "#/components/schemas/TaggedBare" },
            ])
        );
        assert_eq!(
            schema["discriminator"],
            json!({
                "propertyName": "kind",
                "mapping": {
                    "with_fields": "#/components/schemas/TaggedWithFields",
                    "wraps": "#/components/schemas/TaggedWraps",
                    "bare": "#/components/schemas/TaggedBare",
                },
            })
        );
        assert!(schema["description"]
            .as_str()
            .is_some_and(|d| d.contains("must accept")));
        let variants = named(&variants);
        let fields = &variants["TaggedWithFields"];
        assert_eq!(fields["type"], "object");
        assert_eq!(fields["description"], "One with fields.");
        assert_eq!(fields["properties"]["kind"]["enum"], json!(["with_fields"]));
        assert_eq!(fields["properties"]["id"]["type"], "string");
        // A newtype variant of a tagged enum is derived as an `allOf` of its type and the tag.
        let wraps = &variants["TaggedWraps"];
        assert_eq!(wraps["allOf"][0]["$ref"], "#/components/schemas/Inner");
        assert_eq!(
            wraps["allOf"][1]["properties"]["kind"]["enum"],
            json!(["wraps"])
        );
        assert_eq!(variants["TaggedBare"]["required"], json!(["kind"]));
    }

    #[test]
    fn an_external_enum_names_its_object_variants_and_keeps_text_inline() {
        let (schema, variants) = normalize("External", External::schema(), &[], &[]);
        let schema = json_of(&schema);
        assert_eq!(schema["discriminator"], Value::Null);
        let branches = schema["oneOf"].as_array().expect("a oneOf");
        assert_eq!(branches[0]["$ref"], "#/components/schemas/ExternalItem");
        assert_eq!(
            branches[1]["$ref"],
            "#/components/schemas/ExternalBeforeUnstarted"
        );
        // A unit variant of an externally tagged enum is a text value, which needs no name.
        assert_eq!(branches[2]["type"], "string");
        assert_eq!(branches[2]["enum"], json!(["front"]));
        let variants = named(&variants);
        assert_eq!(variants["ExternalItem"]["required"], json!(["item"]));
        assert_eq!(
            variants["ExternalItem"]["properties"]["item"]["$ref"],
            "#/components/schemas/Inner"
        );
        assert_eq!(
            variants["ExternalBeforeUnstarted"]["required"],
            json!(["before_unstarted"])
        );
    }

    #[test]
    fn a_nullable_field_is_any_of_and_a_left_out_one_a_plain_ref() {
        // utoipa derives an Option of a named type as `oneOf [null, $ref]`, the description
        // on the `$ref`.
        let derived = json_of(&Fields::schema());
        assert_eq!(derived["properties"]["shown"]["oneOf"][0]["type"], "null");

        let (schema, variants) = normalize("Fields", Fields::schema(), &["hidden"], &[]);
        assert!(variants.is_empty());
        let schema = json_of(&schema);
        assert_eq!(
            schema["properties"]["shown"],
            json!({
                "anyOf": [{ "$ref": "#/components/schemas/Inner" }, { "type": "null" }],
                "description": "Written as null.",
            })
        );
        assert_eq!(
            schema["properties"]["hidden"],
            json!({ "$ref": "#/components/schemas/Inner", "description": "Left out." })
        );
        assert_eq!(
            schema["properties"]["many"]["items"]["anyOf"][1],
            json!({ "type": "null" })
        );
        let required = schema["required"].as_array().cloned().unwrap_or_default();
        assert!(!required.contains(&json!("hidden")));
        assert!(!required.contains(&json!("shown")));
        assert!(required.contains(&json!("many")));
    }

    #[test]
    fn nullable_is_any_of_the_schema_and_null() {
        let schema = json_of(&nullable(Ref::from_schema_name("Inner").into()));
        assert_eq!(
            schema,
            json!({ "anyOf": [{ "$ref": "#/components/schemas/Inner" }, { "type": "null" }] })
        );
    }

    #[test]
    fn pascal_joins_the_words_of_a_wire_value() {
        assert_eq!(pascal("queue_item"), "QueueItem");
        assert_eq!(pascal("queue.item_added"), "QueueItemAdded");
        assert_eq!(pascal("Run"), "Run");
        assert_eq!(pascal("before-unstarted"), "BeforeUnstarted");
    }

    crate::__schema_twin! {
        omitted("other");
        /// A type that refers to itself. A client must accept a `kind` it doesn't know.
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(tag = "kind", rename_all = "snake_case")]
        enum Selfish {
            /// With another of itself.
            Nested {
                #[serde(default, skip_serializing_if = "Option::is_none")]
                other: Option<Box<Selfish>>,
                inner: Option<Inner>,
            },
            Leaf,
        }
    }

    crate::__schema_twin! {
        derive(::utoipa::ToSchema);
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        struct Holds<P> {
            payload: P,
            selfish: Option<Selfish>,
        }
    }

    #[test]
    fn a_twin_keeps_the_type_and_its_json() {
        let value = Selfish::Nested {
            other: Some(Box::new(Selfish::Leaf)),
            inner: None,
        };
        let json = serde_json::to_value(&value).expect("serializes");
        assert_eq!(
            json,
            json!({ "kind": "nested", "other": { "kind": "leaf" }, "inner": null })
        );
        assert_eq!(
            serde_json::from_value::<Selfish>(json).expect("reads"),
            value
        );
    }

    #[test]
    fn a_twin_names_its_variants_and_collects_a_type_that_refers_to_itself_once() {
        assert_eq!(Selfish::name(), "Selfish");
        let schema = json_of(&Selfish::schema());
        assert_eq!(schema["discriminator"]["propertyName"], "kind");
        let mut schemas = Schemas::new();
        Selfish::schemas(&mut schemas);
        let names = schemas.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>();
        assert!(names.contains(&"SelfishNested"), "{names:?}");
        assert!(names.contains(&"SelfishLeaf"), "{names:?}");
        assert!(names.contains(&"Inner"), "{names:?}");
        let nested = named(&schemas)["SelfishNested"].clone();
        assert_eq!(
            nested["properties"]["other"]["$ref"],
            "#/components/schemas/Selfish"
        );
        assert_eq!(nested["properties"]["inner"]["anyOf"][1]["type"], "null");
    }

    #[test]
    fn a_generic_twin_composes_its_parameter() {
        assert_eq!(<Holds<Inner>>::name(), "Holds");
        let schema = json_of(&<Holds<Inner> as PartialSchema>::schema());
        assert_eq!(
            schema["properties"]["selfish"]["anyOf"][0]["$ref"],
            "#/components/schemas/Selfish"
        );
        let mut schemas = Schemas::new();
        <Holds<Inner>>::schemas(&mut schemas);
        assert!(schemas.iter().any(|(n, _)| n == "Selfish"));
    }
}
