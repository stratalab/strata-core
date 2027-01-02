use super::{Deserialize, Serialize, Value};

/// Vector distance metric exposed through the command boundary.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "idl-tooling", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum VectorDistanceMetric {
    /// Cosine similarity.
    #[default]
    Cosine,
    /// Euclidean similarity.
    Euclidean,
    /// Raw dot product.
    DotProduct,
}

/// Scalar value used by vector metadata filters.
///
/// A caller writes it as a plain JSON scalar (`"en"`, `3`, `true`, `null`) or
/// in the tagged form (`{"type":"string","value":"en"}`); both read the same
/// (#3121). It is written in the tagged form.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "type", content = "value")]
pub enum VectorScalar {
    /// JSON null.
    Null,
    /// Boolean scalar.
    Bool(bool),
    /// Numeric scalar.
    Number(f64),
    /// String scalar.
    String(String),
}

/// The tagged spelling of [`VectorScalar`], which every caller had to write
/// before plain scalars were accepted, and which it serializes to.
#[derive(Deserialize)]
#[cfg_attr(feature = "idl-tooling", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case", tag = "type", content = "value")]
enum TaggedVectorScalar {
    /// JSON null.
    Null,
    /// Boolean scalar.
    Bool(bool),
    /// Numeric scalar.
    Number(f64),
    /// String scalar.
    String(String),
}

impl From<TaggedVectorScalar> for VectorScalar {
    fn from(value: TaggedVectorScalar) -> Self {
        match value {
            TaggedVectorScalar::Null => Self::Null,
            TaggedVectorScalar::Bool(value) => Self::Bool(value),
            TaggedVectorScalar::Number(value) => Self::Number(value),
            TaggedVectorScalar::String(value) => Self::String(value),
        }
    }
}

/// What a filter `value` may be, named as JSON: serde's own wording for the
/// tagged enum ("expected adjacently tagged enum `VectorScalar`") named a Rust
/// type and no JSON a caller could write (#3121).
const VECTOR_SCALAR_EXPECTING: &str = "a JSON string, number, boolean or null (e.g. \"en\"), \
     or the tagged form {\"type\":\"string\",\"value\":\"en\"}";

impl<'de> Deserialize<'de> for VectorScalar {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ScalarVisitor;

        impl<'de> serde::de::Visitor<'de> for ScalarVisitor {
            type Value = VectorScalar;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(VECTOR_SCALAR_EXPECTING)
            }

            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(VectorScalar::Null)
            }

            fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(VectorScalar::Null)
            }

            fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
                Ok(VectorScalar::Bool(value))
            }

            // JSON numbers reach a filter as `f64`, the tagged form's type.
            #[allow(clippy::cast_precision_loss)]
            fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
                Ok(VectorScalar::Number(value as f64))
            }

            #[allow(clippy::cast_precision_loss)]
            fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
                Ok(VectorScalar::Number(value as f64))
            }

            fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
                Ok(VectorScalar::Number(value))
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(VectorScalar::String(value.to_owned()))
            }

            fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(VectorScalar::String(value))
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                TaggedVectorScalar::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(VectorScalar::from)
            }
        }

        deserializer.deserialize_any(ScalarVisitor)
    }
}

/// The hand-written `Deserialize` above reads plain scalars as well as the
/// tagged form; the schema must say the same, so it is written by hand too:
/// the four plain scalars, then the tagged variants as derived.
#[cfg(feature = "idl-tooling")]
impl schemars::JsonSchema for VectorScalar {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "VectorScalar".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let tagged = <TaggedVectorScalar as schemars::JsonSchema>::json_schema(generator);
        let mut variants = vec![
            serde_json::json!({ "type": "string", "description": "String scalar." }),
            serde_json::json!({ "type": "number", "description": "Numeric scalar." }),
            serde_json::json!({ "type": "boolean", "description": "Boolean scalar." }),
            serde_json::json!({ "type": "null", "description": "JSON null." }),
        ];
        let tagged_variants = tagged
            .get("oneOf")
            .and_then(serde_json::Value::as_array)
            .expect("the derived tagged schema is a oneOf");
        variants.extend(tagged_variants.iter().cloned());
        schemars::json_schema!({
            "description": "Scalar value used by vector metadata filters: a plain JSON scalar, or the tagged form `{\"type\": \"string\", \"value\": \"en\"}`.",
            "oneOf": variants
        })
    }
}

impl From<bool> for VectorScalar {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i32> for VectorScalar {
    fn from(value: i32) -> Self {
        Self::Number(f64::from(value))
    }
}

impl From<f64> for VectorScalar {
    fn from(value: f64) -> Self {
        Self::Number(value)
    }
}

impl From<&str> for VectorScalar {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

/// Vector metadata filter operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "idl-tooling", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum VectorFilterOp {
    /// Top-level equality.
    Eq,
}

/// One vector metadata filter condition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "idl-tooling", derive(schemars::JsonSchema))]
pub struct VectorFilterCondition {
    field: String,
    op: VectorFilterOp,
    value: VectorScalar,
}

impl VectorFilterCondition {
    /// Creates a vector metadata filter condition.
    pub fn new(field: impl Into<String>, op: VectorFilterOp, value: VectorScalar) -> Self {
        Self {
            field: field.into(),
            op,
            value,
        }
    }

    /// Creates an equality condition.
    pub fn eq(field: impl Into<String>, value: impl Into<VectorScalar>) -> Self {
        Self::new(field, VectorFilterOp::Eq, value.into())
    }

    /// Returns the metadata field.
    pub fn field(&self) -> &str {
        &self.field
    }

    /// Returns the filter operation.
    pub const fn op(&self) -> VectorFilterOp {
        self.op
    }

    /// Returns the comparison value.
    pub const fn value(&self) -> &VectorScalar {
        &self.value
    }

    /// Consumes the condition.
    pub fn into_parts(self) -> (String, VectorFilterOp, VectorScalar) {
        (self.field, self.op, self.value)
    }
}

/// AND-composed vector metadata filter.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "idl-tooling", derive(schemars::JsonSchema))]
pub struct VectorMetadataFilter {
    conditions: Vec<VectorFilterCondition>,
}

impl VectorMetadataFilter {
    /// Creates a vector metadata filter.
    pub fn new(conditions: Vec<VectorFilterCondition>) -> Self {
        Self { conditions }
    }

    /// Returns filter conditions.
    pub fn conditions(&self) -> &[VectorFilterCondition] {
        &self.conditions
    }

    /// Consumes the filter.
    pub fn into_conditions(self) -> Vec<VectorFilterCondition> {
        self.conditions
    }
}

/// One vector batch upsert entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "idl-tooling", derive(schemars::JsonSchema))]
pub struct BatchVectorEntry {
    key: String,
    /// Dense embedding at wire (f64) precision; narrowed to the stored f32 by the
    /// engine, which rejects values that underflow or overflow f32.
    vector: Vec<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata: Option<Value>,
}

impl BatchVectorEntry {
    /// Creates a vector batch upsert entry.
    pub fn new(key: impl Into<String>, vector: Vec<f64>, metadata: Option<Value>) -> Self {
        Self {
            key: key.into(),
            vector,
            metadata,
        }
    }

    /// Returns the vector key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the embedding.
    pub fn vector(&self) -> &[f64] {
        &self.vector
    }

    /// Returns optional metadata.
    pub const fn metadata(&self) -> Option<&Value> {
        self.metadata.as_ref()
    }

    /// Consumes the entry.
    pub fn into_parts(self) -> (String, Vec<f64>, Option<Value>) {
        (self.key, self.vector, self.metadata)
    }
}

#[cfg(test)]
mod tests {
    use super::{VectorFilterCondition, VectorMetadataFilter, VectorScalar};

    fn scalar(json: &str) -> Result<VectorScalar, serde_json::Error> {
        serde_json::from_str(json)
    }

    /// #3121: a plain JSON scalar reads as the scalar it is, and the tagged
    /// form still reads the same.
    #[test]
    fn a_filter_value_reads_plain_or_tagged() {
        let cases = [
            (
                r#""en""#,
                r#"{"type":"string","value":"en"}"#,
                VectorScalar::from("en"),
            ),
            (
                "3",
                r#"{"type":"number","value":3}"#,
                VectorScalar::Number(3.0),
            ),
            (
                "-2",
                r#"{"type":"number","value":-2}"#,
                VectorScalar::Number(-2.0),
            ),
            (
                "0.5",
                r#"{"type":"number","value":0.5}"#,
                VectorScalar::Number(0.5),
            ),
            (
                "true",
                r#"{"type":"bool","value":true}"#,
                VectorScalar::Bool(true),
            ),
            ("null", r#"{"type":"null"}"#, VectorScalar::Null),
        ];
        for (plain, tagged, expected) in cases {
            assert_eq!(scalar(plain).expect(plain), expected, "{plain}");
            assert_eq!(scalar(tagged).expect(tagged), expected, "{tagged}");
        }
    }

    /// The wire keeps writing the tagged form, so an output or a stored
    /// request reads back identically wherever it is consumed.
    #[test]
    fn a_filter_value_is_written_tagged() {
        let json = serde_json::to_string(&VectorScalar::from("en")).expect("serializes");
        assert_eq!(json, r#"{"type":"string","value":"en"}"#);
        assert_eq!(scalar(&json).expect("reads back"), VectorScalar::from("en"));
    }

    /// #3121: a value that is neither is refused with the JSON a caller can
    /// write, not serde's name for the Rust type.
    #[test]
    fn a_refused_filter_value_names_the_json_it_wants() {
        let error = scalar("[1]")
            .expect_err("an array is not a scalar")
            .to_string();
        assert!(
            error.contains(r#"{"type":"string","value":"en"}"#),
            "{error}"
        );
        assert!(!error.contains("VectorScalar"), "{error}");
        // A tagged value with the wrong payload keeps serde's precise message.
        assert!(scalar(r#"{"type":"string","value":3}"#).is_err());
        assert!(scalar(r#"{"lang":"en"}"#).is_err());
    }

    /// The whole filter, as `--filter` and the wire take it, with a plain value.
    #[test]
    fn a_filter_with_a_plain_value_reads_as_its_tagged_twin() {
        let plain: VectorMetadataFilter =
            serde_json::from_str(r#"{"conditions":[{"field":"lang","op":"eq","value":"en"}]}"#)
                .expect("plain filter");
        let tagged: VectorMetadataFilter = serde_json::from_str(
            r#"{"conditions":[{"field":"lang","op":"eq","value":{"type":"string","value":"en"}}]}"#,
        )
        .expect("tagged filter");
        assert_eq!(plain, tagged);
        assert_eq!(
            plain,
            VectorMetadataFilter::new(vec![VectorFilterCondition::eq("lang", "en")])
        );
    }
}
