// Adapted from ipab-kernel ipab-store (MIT, silvermoon.work team).
//! `.bundle.yaml` manifest parsing, type normalization,
//! and canonical DAG-CBOR TID derivation.

use std::collections::HashSet;

use ipab_core_types::{BundleRelativePath, Cid, Manifest};
use serde_json::{Map, Number, Value};
use yaml_rust2::parser::{Event, Parser, Tag};
use yaml_rust2::scanner::TScalarStyle;

use crate::blockstore::{compute_cid, CODEC_DAG_CBOR};
use crate::error::StoreError;

/// Maximum `.bundle.yaml` source size in UTF-8 bytes (64 KiB).
pub const MAX_MANIFEST_BYTES: usize = 64 * 1024;

/// Maximum JSON Schema / type data nesting depth.
pub const MAX_TYPE_DEPTH: usize = 64;

/// Maximum JSON Schema / type data node count.
pub const MAX_TYPE_NODES: usize = 100_000;

/// Maximum canonical DAG-CBOR encoded type block size (1 MiB).
pub const MAX_TYPE_CANONICAL_BYTES: usize = 1024 * 1024;

/// Normalized pure bundle type (`{contentType, schema?}`).
struct NormalizedBundleType {
    content_type: String,
    schema: Option<Value>,
}

fn invalid_bundle(msg: impl Into<String>) -> StoreError {
    StoreError::InvalidBundle(msg.into())
}

/// Strictly parse a single UTF-8 YAML 1.2 JSON-compatible document into `serde_json::Value`.
/// Rejects invalid UTF-8, multiple documents, aliases, non-JSON tags, non-string mapping keys,
/// duplicate keys at any depth, and non-finite numbers (.nan / .inf).
fn parse_strict_yaml_to_json(yaml_bytes: &[u8]) -> Result<Value, StoreError> {
    let text = std::str::from_utf8(yaml_bytes)
        .map_err(|_| invalid_bundle("YAML source is not valid UTF-8"))?;

    let mut parser = Parser::new_from_str(text);
    if next(&mut parser)? != Event::StreamStart {
        return Err(invalid_bundle("missing YAML StreamStart"));
    }
    if next(&mut parser)? != Event::DocumentStart {
        return Err(invalid_bundle("empty YAML document"));
    }
    let value = parse_yaml_value(&mut parser, 0, &mut 0)?;

    if next(&mut parser)? != Event::DocumentEnd {
        return Err(invalid_bundle("expected YAML DocumentEnd"));
    }
    if next(&mut parser)? != Event::StreamEnd {
        return Err(invalid_bundle("multiple YAML documents are not allowed"));
    }

    Ok(value)
}

fn next(parser: &mut Parser<impl Iterator<Item = char>>) -> Result<Event, StoreError> {
    parser
        .next_token()
        .map(|(event, _)| event)
        .map_err(|e| invalid_bundle(e.to_string()))
}

fn validate_json_tag(tag: &Option<Tag>) -> Result<Option<&str>, StoreError> {
    match tag {
        None => Ok(None),
        Some(t) => {
            if t.handle == "tag:yaml.org,2002:" || t.handle == "!!" {
                match t.suffix.as_str() {
                    "null" | "bool" | "int" | "float" | "str" | "seq" | "map" => {
                        Ok(Some(t.suffix.as_str()))
                    }
                    _ => Err(invalid_bundle("unsupported non-JSON YAML tag")),
                }
            } else {
                Err(invalid_bundle("unsupported custom YAML tag"))
            }
        }
    }
}

fn parse_yaml_scalar(
    val: &str,
    style: TScalarStyle,
    tag: &Option<Tag>,
) -> Result<Value, StoreError> {
    let tag_name = validate_json_tag(tag)?;

    // Quoted or block scalars are strings unless explicitly tagged otherwise.
    let is_plain = matches!(style, TScalarStyle::Plain);
    if !is_plain || tag_name == Some("str") {
        if tag_name.is_some() && tag_name != Some("str") {
            return Err(invalid_bundle("incompatible YAML tag on quoted scalar"));
        }
        return Ok(Value::String(val.to_string()));
    }

    if let Some(t) = tag_name {
        return match t {
            "null" => {
                if val.is_empty() || val == "null" || val == "Null" || val == "NULL" || val == "~" {
                    Ok(Value::Null)
                } else {
                    Err(invalid_bundle("invalid !!null scalar"))
                }
            }
            "bool" => match val {
                "true" | "True" | "TRUE" => Ok(Value::Bool(true)),
                "false" | "False" | "FALSE" => Ok(Value::Bool(false)),
                _ => Err(invalid_bundle("invalid !!bool scalar")),
            },
            "int" => parse_yaml_int(val),
            "float" => parse_yaml_float(val),
            _ => Err(invalid_bundle("unexpected tag on scalar")),
        };
    }

    // Plain untagged YAML 1.2 Core Schema (restricted to JSON-compatible values)
    match val {
        "" | "null" | "Null" | "NULL" | "~" => return Ok(Value::Null),
        "true" | "True" | "TRUE" => return Ok(Value::Bool(true)),
        "false" | "False" | "FALSE" => return Ok(Value::Bool(false)),
        ".nan" | ".NaN" | ".NAN" | ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF"
        | "-.inf" | "-.Inf" | "-.INF" => {
            return Err(invalid_bundle("non-finite YAML numbers are not allowed"));
        }
        _ => {}
    }

    let digits = val.strip_prefix(['-', '+']).unwrap_or(val);
    if digits
        .strip_prefix("0x")
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_hexdigit()))
        || digits.strip_prefix("0o").is_some_and(|digits| {
            !digits.is_empty() && digits.bytes().all(|b| matches!(b, b'0'..=b'7'))
        })
    {
        return Err(invalid_bundle("non-decimal YAML numbers are not allowed"));
    }
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return parse_yaml_int(val);
    }
    if looks_like_yaml_float(val) {
        return parse_yaml_float(val);
    }
    Ok(Value::String(val.to_string()))
}

fn parse_yaml_int(val: &str) -> Result<Value, StoreError> {
    if val.is_empty() {
        return Err(invalid_bundle("empty int"));
    }
    let (neg, digits) = if let Some(rest) = val.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = val.strip_prefix('+') {
        (false, rest)
    } else {
        (false, val)
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid_bundle("not a decimal integer"));
    }
    if neg {
        let n = val
            .parse::<i64>()
            .map_err(|_| invalid_bundle("integer out of i64 range"))?;
        Ok(Value::Number(Number::from(n)))
    } else {
        let n = digits
            .parse::<u64>()
            .map_err(|_| invalid_bundle("integer out of u64 range"))?;
        Ok(Value::Number(Number::from(n)))
    }
}

fn looks_like_yaml_float(val: &str) -> bool {
    val.contains(['.', 'e', 'E']) && val.parse::<f64>().is_ok()
}

fn parse_yaml_float(val: &str) -> Result<Value, StoreError> {
    let f = val
        .parse::<f64>()
        .map_err(|_| invalid_bundle("invalid float"))?;
    if !f.is_finite() {
        return Err(invalid_bundle("non-finite float is not allowed"));
    }
    let num = Number::from_f64(f).ok_or_else(|| invalid_bundle("non-JSON float"))?;
    Ok(Value::Number(num))
}

fn parse_yaml_value(
    parser: &mut Parser<impl Iterator<Item = char>>,
    depth: usize,
    nodes: &mut usize,
) -> Result<Value, StoreError> {
    if depth > MAX_TYPE_DEPTH {
        return Err(invalid_bundle("YAML nesting depth exceeds limit"));
    }
    *nodes += 1;
    if *nodes > MAX_TYPE_NODES {
        return Err(invalid_bundle("YAML node count exceeds limit"));
    }
    match next(parser)? {
        Event::Scalar(val, style, 0, tag) => parse_yaml_scalar(&val, style, &tag),
        Event::SequenceStart(0, tag) => {
            if let Some(t) = validate_json_tag(&tag)? {
                if t != "seq" {
                    return Err(invalid_bundle("invalid tag on YAML sequence"));
                }
            }
            let mut arr = Vec::new();
            while parser.peek().map_err(|e| invalid_bundle(e.to_string()))?.0 != Event::SequenceEnd
            {
                arr.push(parse_yaml_value(parser, depth + 1, nodes)?);
            }
            next(parser)?;
            Ok(Value::Array(arr))
        }
        Event::MappingStart(0, tag) => {
            if let Some(t) = validate_json_tag(&tag)? {
                if t != "map" {
                    return Err(invalid_bundle("invalid tag on YAML mapping"));
                }
            }
            let mut map = Map::new();
            while parser.peek().map_err(|e| invalid_bundle(e.to_string()))?.0 != Event::MappingEnd {
                let key = match next(parser)? {
                    Event::Scalar(val, style, 0, tag) => {
                        match parse_yaml_scalar(&val, style, &tag)? {
                            Value::String(s) if s != "<<" => s,
                            _ => {
                                return Err(invalid_bundle(
                                    "YAML mapping keys must be strings, not merge keys",
                                ))
                            }
                        }
                    }
                    _ => return Err(invalid_bundle("YAML mapping keys must be strings")),
                };
                if map.contains_key(&key) {
                    return Err(invalid_bundle(format!("duplicate YAML mapping key: {key}")));
                }
                let v = parse_yaml_value(parser, depth + 1, nodes)?;
                map.insert(key, v);
            }
            next(parser)?;
            Ok(Value::Object(map))
        }
        Event::Alias(_)
        | Event::Scalar(..)
        | Event::SequenceStart(..)
        | Event::MappingStart(..) => {
            Err(invalid_bundle("YAML anchors and aliases are not allowed"))
        }
        _ => Err(invalid_bundle("unexpected YAML event")),
    }
}

/// Parse and validate `.bundle.yaml` source bytes into the five-field [`Manifest`].
pub fn parse_bundle_manifest(yaml_bytes: &[u8]) -> Result<Manifest, StoreError> {
    if yaml_bytes.len() > MAX_MANIFEST_BYTES {
        return Err(invalid_bundle(format!(
            "manifest exceeds {MAX_MANIFEST_BYTES} byte limit"
        )));
    }
    let root = parse_strict_yaml_to_json(yaml_bytes)?;
    let map = root
        .as_object()
        .ok_or_else(|| invalid_bundle("manifest root must be a YAML mapping"))?;

    for key in map.keys() {
        if !matches!(
            key.as_str(),
            "title" | "description" | "entry" | "type" | "preview"
        ) {
            return Err(invalid_bundle(format!("undeclared manifest field: {key}")));
        }
    }

    let optional_string = |key| match map.get(key) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(invalid_bundle(format!("manifest '{key}' must be a string"))),
    };
    let title = optional_string("title")?;
    let description = optional_string("description")?;

    let entry_str = map
        .get("entry")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_bundle("manifest missing string field 'entry'"))?;
    let entry = BundleRelativePath::parse(entry_str).map_err(|e| invalid_bundle(e.to_string()))?;

    let type_str = map
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_bundle("manifest missing string field 'type'"))?;
    let r#type = BundleRelativePath::parse(type_str).map_err(|e| invalid_bundle(e.to_string()))?;

    let preview = match map.get("preview") {
        None => None,
        Some(Value::String(s)) => {
            Some(BundleRelativePath::parse(s).map_err(|e| invalid_bundle(e.to_string()))?)
        }
        Some(_) => {
            return Err(invalid_bundle(
                "manifest 'preview' must be a non-null string when declared",
            ));
        }
    };

    let manifest = Manifest {
        title,
        description,
        entry,
        r#type,
        preview,
    };
    Ok(manifest)
}

fn is_rfc9110_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn is_valid_token(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(is_rfc9110_token_char)
}

/// Validate RFC 9110 MIME media type syntax (`type/subtype *(; param=value)`), preserving spelling.
fn validate_mime_type(s: &str) -> Result<(), StoreError> {
    let (essence, mut tail) = s.find(';').map_or((s, ""), |index| s.split_at(index));
    let (ty, subty) = essence
        .trim_matches([' ', '\t'])
        .split_once('/')
        .ok_or_else(|| invalid_bundle("contentType must be 'type/subtype'"))?;
    if !is_valid_token(ty) || !is_valid_token(subty) {
        return Err(invalid_bundle("invalid MIME type/subtype token"));
    }
    while !tail.is_empty() {
        let parameter = tail
            .strip_prefix(';')
            .ok_or_else(|| invalid_bundle("expected MIME parameter separator"))?
            .trim_start_matches([' ', '\t']);
        let (name, value) = parameter
            .split_once('=')
            .ok_or_else(|| invalid_bundle("invalid MIME parameter"))?;
        if !is_valid_token(name) {
            return Err(invalid_bundle("invalid MIME parameter name"));
        }
        let consumed = if let Some(quoted) = value.strip_prefix('"') {
            let mut escaped = false;
            let mut end = None;
            for (index, byte) in quoted.bytes().enumerate() {
                if byte == b'"' && !escaped {
                    end = Some(index + 2);
                    break;
                }
                if !matches!(byte, b'\t' | b' '..=b'~' | 0x80..=0xff) {
                    return Err(invalid_bundle("invalid MIME quoted parameter"));
                }
                escaped = byte == b'\\' && !escaped;
            }
            end.ok_or_else(|| invalid_bundle("unterminated MIME quoted parameter"))?
        } else {
            let len = value
                .bytes()
                .take_while(|&b| is_rfc9110_token_char(b))
                .count();
            if len == 0 {
                return Err(invalid_bundle("invalid MIME parameter value"));
            }
            len
        };
        tail = value[consumed..].trim_start_matches([' ', '\t']);
    }
    Ok(())
}

fn is_valid_json_schema_type_name(s: &str) -> bool {
    matches!(
        s,
        "null" | "boolean" | "object" | "array" | "number" | "string" | "integer"
    )
}

/// Validate structural Draft 2020-12 JSON Schema rules without external reference resolution.
fn validate_json_schema(schema: &Value) -> Result<(), StoreError> {
    match schema {
        Value::Bool(_) => Ok(()),
        Value::Object(map) => {
            if let Some(ty) = map.get("type") {
                match ty {
                    Value::String(s) if is_valid_json_schema_type_name(s) => {}
                    Value::Array(arr) if !arr.is_empty() => {
                        let mut seen = HashSet::new();
                        for item in arr {
                            let Some(s) = item.as_str() else {
                                return Err(invalid_bundle(
                                    "schema 'type' array items must be strings",
                                ));
                            };
                            if !is_valid_json_schema_type_name(s) || !seen.insert(s) {
                                return Err(invalid_bundle(
                                    "invalid or duplicate schema 'type' item",
                                ));
                            }
                        }
                    }
                    _ => return Err(invalid_bundle("invalid JSON Schema 'type' keyword")),
                }
            }
            for key in [
                "$defs",
                "definitions",
                "properties",
                "patternProperties",
                "dependentSchemas",
            ] {
                let Some(props) = map.get(key) else { continue };
                let Some(pmap) = props.as_object() else {
                    return Err(invalid_bundle(format!("schema '{key}' must be an object")));
                };
                for v in pmap.values() {
                    validate_json_schema(v)?;
                }
            }
            for key in [
                "items",
                "additionalProperties",
                "not",
                "if",
                "then",
                "else",
                "contains",
                "propertyNames",
                "unevaluatedItems",
                "unevaluatedProperties",
                "contentSchema",
            ] {
                if let Some(subschema) = map.get(key) {
                    validate_json_schema(subschema)?;
                }
            }
            for (key, value) in map {
                let valid = match key.as_str() {
                    "$id" | "$schema" | "$ref" | "$dynamicRef" | "$anchor" | "$dynamicAnchor"
                    | "$comment" | "title" | "description" | "format" | "pattern"
                    | "contentEncoding" | "contentMediaType" => value.is_string(),
                    "deprecated" | "readOnly" | "writeOnly" | "uniqueItems" => value.is_boolean(),
                    "minItems" | "maxItems" | "minContains" | "maxContains" | "minLength"
                    | "maxLength" | "minProperties" | "maxProperties" => {
                        value.as_f64().is_some_and(|n| n >= 0. && n.fract() == 0.)
                    }
                    "multipleOf" => value.as_f64().is_some_and(|n| n > 0.),
                    "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" => {
                        value.is_number()
                    }
                    "enum" | "examples" => value.is_array(),
                    "$vocabulary" => value
                        .as_object()
                        .is_some_and(|m| m.values().all(Value::is_boolean)),
                    "dependentRequired" => value
                        .as_object()
                        .is_some_and(|m| m.values().all(unique_strings)),
                    "required" => unique_strings(value),
                    _ => true,
                };
                if !valid {
                    return Err(invalid_bundle("invalid JSON Schema keyword value"));
                }
            }
            for kw in ["allOf", "anyOf", "oneOf", "prefixItems"] {
                if let Some(val) = map.get(kw) {
                    let Some(arr) = val.as_array() else {
                        return Err(invalid_bundle(format!("schema '{kw}' must be an array")));
                    };
                    if arr.is_empty() {
                        return Err(invalid_bundle(format!("schema '{kw}' must not be empty")));
                    }
                    for item in arr {
                        validate_json_schema(item)?;
                    }
                }
            }
            Ok(())
        }

        _ => Err(invalid_bundle("JSON Schema must be a boolean or object")),
    }
}

fn unique_strings(value: &Value) -> bool {
    let mut seen = HashSet::new();
    value.as_array().is_some_and(|items| {
        items
            .iter()
            .all(|item| item.as_str().is_some_and(|s| seen.insert(s)))
    })
}

/// Parse and normalize a bundle pure type definition YAML/JSON document.
fn parse_bundle_type(yaml_bytes: &[u8]) -> Result<NormalizedBundleType, StoreError> {
    if yaml_bytes.len() > MAX_TYPE_CANONICAL_BYTES {
        return Err(invalid_bundle("type input exceeds 1 MiB"));
    }
    let Value::Object(mut map) = parse_strict_yaml_to_json(yaml_bytes)? else {
        return Err(invalid_bundle("bundle type root must be a YAML mapping"));
    };

    for key in map.keys() {
        if !matches!(key.as_str(), "contentType" | "schema") {
            return Err(invalid_bundle(format!(
                "undeclared bundle type field: {key}"
            )));
        }
    }

    let Some(Value::String(content_type)) = map.remove("contentType") else {
        return Err(invalid_bundle(
            "bundle type missing string field 'contentType'",
        ));
    };
    validate_mime_type(&content_type)?;

    let schema = map.remove("schema");
    if let Some(schema) = &schema {
        validate_json_schema(schema)?;
    }

    Ok(NormalizedBundleType {
        content_type,
        schema,
    })
}

fn cbor_write_major_uint(major: u8, val: u64, out: &mut Vec<u8>) {
    let prefix = major << 5;
    if val < 24 {
        out.push(prefix | (val as u8));
    } else if val <= u8::MAX as u64 {
        out.push(prefix | 24);
        out.push(val as u8);
    } else if val <= u16::MAX as u64 {
        out.push(prefix | 25);
        out.extend_from_slice(&(val as u16).to_be_bytes());
    } else if val <= u32::MAX as u64 {
        out.push(prefix | 26);
        out.extend_from_slice(&(val as u32).to_be_bytes());
    } else {
        out.push(prefix | 27);
        out.extend_from_slice(&val.to_be_bytes());
    }
}

fn encode_canonical_dag_cbor(val: &Value, out: &mut Vec<u8>) -> Result<(), StoreError> {
    match val {
        Value::Null => out.push(0xf6),
        Value::Bool(false) => out.push(0xf4),
        Value::Bool(true) => out.push(0xf5),
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                cbor_write_major_uint(0, u, out);
            } else if let Some(i) = n.as_i64() {
                if i >= 0 {
                    cbor_write_major_uint(0, i as u64, out);
                } else {
                    cbor_write_major_uint(1, (-1i128 - i as i128) as u64, out);
                }
            } else if let Some(f) = n.as_f64() {
                if !f.is_finite() {
                    return Err(invalid_bundle("DAG-CBOR forbids non-finite floats"));
                }
                out.push(0xfb);
                out.extend_from_slice(&f.to_be_bytes());
            } else {
                return Err(invalid_bundle("unsupported JSON number for DAG-CBOR"));
            }
        }
        Value::String(s) => {
            cbor_write_major_uint(3, s.len() as u64, out);
            out.extend_from_slice(s.as_bytes());
        }
        Value::Array(arr) => {
            cbor_write_major_uint(4, arr.len() as u64, out);
            for item in arr {
                encode_canonical_dag_cbor(item, out)?;
            }
        }
        Value::Object(map) => {
            // Canonical DAG-CBOR map ordering: sort by CBOR-encoded key bytes
            // (shorter UTF-8 byte length first, then bytewise lexicographical).
            let mut entries: Vec<(Vec<u8>, &Value)> = Vec::with_capacity(map.len());
            for (k, v) in map {
                let mut k_bytes = Vec::with_capacity(k.len() + 9);
                cbor_write_major_uint(3, k.len() as u64, &mut k_bytes);
                k_bytes.extend_from_slice(k.as_bytes());
                entries.push((k_bytes, v));
            }
            entries.sort_by(|a, b| a.0.cmp(&b.0));

            cbor_write_major_uint(5, entries.len() as u64, out);
            for (k_bytes, v) in entries {
                out.extend_from_slice(&k_bytes);
                encode_canonical_dag_cbor(v, out)?;
            }
        }
    }
    Ok(())
}

/// Encode a [`NormalizedBundleType`] into canonical DAG-CBOR and compute its `TID`.
fn encode_bundle_type(bundle_type: NormalizedBundleType) -> Result<Cid, StoreError> {
    let mut obj = Map::new();
    obj.insert(
        "contentType".to_string(),
        Value::String(bundle_type.content_type),
    );
    if let Some(schema) = bundle_type.schema {
        obj.insert("schema".to_string(), schema);
    }
    let root = Value::Object(obj);

    let mut dag_cbor = Vec::new();
    encode_canonical_dag_cbor(&root, &mut dag_cbor)?;
    if dag_cbor.len() > MAX_TYPE_CANONICAL_BYTES {
        return Err(invalid_bundle(format!(
            "canonical DAG-CBOR type block exceeds {MAX_TYPE_CANONICAL_BYTES} bytes"
        )));
    }

    Ok(compute_cid(CODEC_DAG_CBOR, &dag_cbor))
}

/// Parse, validate, canonically encode, and hash a bundle type YAML/JSON document.
pub fn parse_and_encode_bundle_type(yaml_bytes: &[u8]) -> Result<Cid, StoreError> {
    let normalized = parse_bundle_type(yaml_bytes)?;
    encode_bundle_type(normalized)
}
