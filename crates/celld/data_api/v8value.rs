// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! The values of `ctx.storage` as JSON, without V8.
//!
//! celld stores a value as V8 writes it, wire version 15, and cells of long ago have JSON
//! text. JSON has its own form for null, booleans, text, numbers, arrays and objects. All
//! else is an object with the key `$`, which names its kind: `undefined`, `number` (NaN,
//! infinities, -0), `bigint`, `utf16` (text with half of a pair, as BASE64), `date`,
//! `regexp`, `error`, `arraybuffer` and the typed arrays (BASE64), `map`, `set`, `object`
//! (one that has a key `$`, or that comes twice), `array` (one that comes twice), and
//! `ref`, which stands for a value that came before under the same `id`.

use std::collections::HashMap;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use serde_json::{json, Map, Number, Value};

/// Why bytes have no JSON, or JSON no bytes.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Corrupt(&'static str),
    Unsupported(String),
    /// The JSON is not one that [`to_json`] writes.
    Json(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Corrupt(what) => write!(f, "the stored value is damaged: {what}"),
            Error::Unsupported(what) => write!(f, "the stored value has {what}"),
            Error::Json(what) => f.write_str(what),
        }
    }
}

/// Values that are nested deeper are refused, because reading them takes stack.
const MAX_DEPTH: usize = 100;
/// A sparse array that is longer is refused: its JSON has every hole.
const MAX_ARRAY: u64 = 1 << 20;

/// The JSON of a stored value.
pub fn to_json(bytes: &[u8]) -> Result<Value, Error> {
    let mut reader = Reader {
        b: bytes,
        at: 0,
        version: 0,
        nodes: vec![],
        ids: vec![],
        depth: 0,
    };
    if reader.byte()? != 0xff {
        return Err(Error::Unsupported("a stub in it".into()));
    }
    reader.version = reader.varint()? as u32;
    if !(13..=15).contains(&reader.version) {
        let version = reader.version;
        return Err(Error::Unsupported(format!("the wire version {version}")));
    }
    let root = reader.value()?;
    if reader.peek_tag().is_some() {
        return Err(Error::Corrupt("bytes after the value"));
    }
    Ok(Encoder::new(&reader.nodes).encode(&root))
}

/// The JSON of a value from before V8 wrote them: JSON text.
pub fn text_to_json(text: &str) -> Result<Value, Error> {
    fn tag(value: Value) -> Value {
        match value {
            Value::Array(items) => Value::Array(items.into_iter().map(tag).collect()),
            Value::Object(fields) => {
                let is_tagged = fields.contains_key("$");
                let fields = fields.into_iter().map(|(key, value)| (key, tag(value)));
                let fields = Value::Object(fields.collect());
                match is_tagged {
                    true => json!({"$": "object", "v": fields}),
                    false => fields,
                }
            }
            value => value,
        }
    }
    let value = serde_json::from_str(text);
    value
        .map(tag)
        .map_err(|_| Error::Corrupt("text that is not JSON"))
}

/// The bytes that V8 reads as the value of this JSON.
pub fn from_json(value: &Value) -> Result<Vec<u8>, Error> {
    let mut writer = Writer {
        out: vec![0xff, 15],
        written: 0,
        ids: HashMap::new(),
        depth: 0,
    };
    writer.value(value)?;
    Ok(writer.out)
}

struct Writer {
    out: Vec<u8>,
    /// How many objects are written. V8 counts them the same way for its references.
    written: u64,
    /// The `id` of the JSON, and the number of the object.
    ids: HashMap<u64, u64>,
    depth: usize,
}

const VIEWS: [(&str, u8, usize); 12] = [
    ("Int8Array", b'b', 1),
    ("Uint8Array", b'B', 1),
    ("Uint8ClampedArray", b'C', 1),
    ("Int16Array", b'w', 2),
    ("Uint16Array", b'W', 2),
    ("Int32Array", b'd', 4),
    ("Uint32Array", b'D', 4),
    ("Float32Array", b'f', 4),
    ("Float64Array", b'F', 8),
    ("BigInt64Array", b'q', 8),
    ("BigUint64Array", b'Q', 8),
    ("DataView", b'?', 1),
];

const ERRORS: [(&str, u8); 6] = [
    ("EvalError", b'E'),
    ("RangeError", b'R'),
    ("ReferenceError", b'F'),
    ("SyntaxError", b'S'),
    ("TypeError", b'T'),
    ("URIError", b'U'),
];

const FLAGS: [(u64, char); 8] = [
    (7, 'd'),
    (0, 'g'),
    (1, 'i'),
    (2, 'm'),
    (5, 's'),
    (4, 'u'),
    (8, 'v'),
    (3, 'y'),
];

impl Writer {
    fn varint(&mut self, mut number: u64) {
        while number >= 0x80 {
            self.out.push(number as u8 | 0x80);
            number >>= 7;
        }
        self.out.push(number as u8);
    }

    fn text(&mut self, text: &str) {
        if text.chars().all(|c| u32::from(c) < 256) {
            self.out.push(b'"');
            self.varint(text.chars().count() as u64);
            self.out.extend(text.chars().map(|c| c as u8));
        } else {
            self.units(&text.encode_utf16().collect::<Vec<_>>());
        }
    }

    fn units(&mut self, units: &[u16]) {
        let bytes = 2 * units.len() as u64;
        let mut size = 1;
        while bytes >> (7 * size) > 0 {
            size += 1;
        }
        // V8 reads the units in place, so they begin at an even byte.
        if (self.out.len() + 1 + size) % 2 == 1 {
            self.out.push(0);
        }
        self.out.push(b'c');
        self.varint(bytes);
        self.out
            .extend(units.iter().flat_map(|unit| unit.to_le_bytes()));
    }

    fn double(&mut self, number: f64) {
        self.out.extend(number.to_le_bytes());
    }

    fn number(&mut self, number: f64) {
        let small = number as i32;
        if f64::from(small) == number && !(number == 0.0 && number.is_sign_negative()) {
            self.out.push(b'I');
            self.varint(u64::from(((small << 1) ^ (small >> 31)) as u32));
        } else {
            self.out.push(b'N');
            self.double(number);
        }
    }

    /// An object begins. A `ref` to `id` means it from now on.
    fn object(&mut self, id: Option<u64>) {
        if let Some(id) = id {
            self.ids.insert(id, self.written);
        }
        self.written += 1;
    }

    fn value(&mut self, value: &Value) -> Result<(), Error> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            let error = format!("the value is nested deeper than {MAX_DEPTH} levels");
            return Err(Error::Json(error));
        }
        match value {
            Value::Null => self.out.push(b'0'),
            Value::Bool(true) => self.out.push(b'T'),
            Value::Bool(false) => self.out.push(b'F'),
            Value::Number(number) => {
                let double = number.as_f64().unwrap_or(f64::INFINITY);
                let exact = number.as_i64().map(i64::unsigned_abs).or(number.as_u64());
                if !double.is_finite() || exact.is_some_and(|number| number > 1 << 53) {
                    let error = format!("{number} is no number of JavaScript, a bigint is one");
                    return Err(Error::Json(error));
                }
                self.number(double);
            }
            Value::String(text) => self.text(text),
            Value::Array(items) => self.array(None, items)?,
            Value::Object(fields) => match fields.get("$") {
                None => self.fields(None, fields)?,
                Some(Value::String(kind)) => self.tagged(kind, fields)?,
                Some(_) => return Err(Error::Json("the key $ names no kind".into())),
            },
        }
        self.depth -= 1;
        Ok(())
    }

    fn array(&mut self, id: Option<u64>, items: &[Value]) -> Result<(), Error> {
        self.object(id);
        self.out.push(b'A');
        self.varint(items.len() as u64);
        for item in items {
            self.value(item)?;
        }
        self.out.push(b'$');
        self.varint(0);
        self.varint(items.len() as u64);
        Ok(())
    }

    fn fields(&mut self, id: Option<u64>, fields: &Map<String, Value>) -> Result<(), Error> {
        self.object(id);
        self.out.push(b'o');
        for (key, value) in fields {
            self.text(key);
            self.value(value)?;
        }
        self.out.push(b'{');
        self.varint(fields.len() as u64);
        Ok(())
    }

    fn tagged(&mut self, kind: &str, fields: &Map<String, Value>) -> Result<(), Error> {
        let wrong = || Error::Json(format!("the value of kind {kind:?} is not complete"));
        let inner = fields.get("v");
        let id = fields.get("id").and_then(Value::as_u64);
        let text = |name: &str| fields.get(name).and_then(Value::as_str).ok_or_else(wrong);
        let bytes = || BASE64.decode(text("v")?).map_err(|_| wrong());
        let items = || inner.and_then(Value::as_array).ok_or_else(wrong);
        match kind {
            "undefined" => self.out.push(b'_'),
            "number" => match text("v")? {
                "NaN" => self.number(f64::NAN),
                "Infinity" => self.number(f64::INFINITY),
                "-Infinity" => self.number(f64::NEG_INFINITY),
                "-0" => self.number(-0.0),
                _ => return Err(wrong()),
            },
            "bigint" => self.bigint(text("v")?).ok_or_else(wrong)?,
            "utf16" => {
                let bytes = bytes()?;
                let units = bytes.chunks(2).map(|unit| match unit {
                    [low, high] => Ok(u16::from_le_bytes([*low, *high])),
                    _ => Err(wrong()),
                });
                self.units(&units.collect::<Result<Vec<_>, _>>()?);
            }
            "date" => {
                self.object(None);
                self.out.push(b'D');
                self.double(inner.and_then(Value::as_f64).unwrap_or(f64::NAN));
            }
            "regexp" => {
                let mut bits = 0;
                for flag in text("flags")?.chars() {
                    let known = FLAGS.iter().find(|(_, known)| *known == flag);
                    bits |= 1 << known.ok_or_else(wrong)?.0;
                }
                self.object(None);
                self.out.push(b'R');
                self.text(text("source")?);
                self.varint(bits);
            }
            "error" => {
                let name = text("name")?;
                self.object(None);
                self.out.push(b'r');
                if let Some((_, tag)) = ERRORS.iter().find(|(known, _)| *known == name) {
                    self.out.push(*tag);
                }
                self.out.push(b'm');
                self.text(text("message")?);
                self.out.push(b'.');
            }
            "arraybuffer" => self.buffer(&bytes()?),
            "map" => {
                let pairs = items()?;
                self.object(id);
                self.out.push(b';');
                for pair in pairs {
                    let Some([key, value]) = pair.as_array().map(Vec::as_slice) else {
                        return Err(wrong());
                    };
                    self.value(key)?;
                    self.value(value)?;
                }
                self.out.push(b':');
                self.varint(2 * pairs.len() as u64);
            }
            "set" => {
                let items = items()?;
                self.object(id);
                self.out.push(b'\'');
                for item in items {
                    self.value(item)?;
                }
                self.out.push(b',');
                self.varint(items.len() as u64);
            }
            "array" => self.array(id, items()?)?,
            "object" => {
                let inner = inner.and_then(Value::as_object).ok_or_else(wrong)?;
                self.fields(id, inner)?;
            }
            "ref" => {
                let known = id.and_then(|id| self.ids.get(&id)).copied();
                self.out.push(b'^');
                self.varint(known.ok_or_else(wrong)?);
            }
            _ => {
                let view = VIEWS.iter().find(|(name, _, _)| *name == kind);
                let (_, tag, size) =
                    view.ok_or_else(|| Error::Json(format!("{kind:?} is no kind of value")))?;
                let bytes = bytes()?;
                if bytes.len() % size != 0 {
                    return Err(wrong());
                }
                self.buffer(&bytes);
                self.object(None);
                self.out.extend([b'V', *tag]);
                self.varint(0);
                self.varint(bytes.len() as u64);
                self.varint(0);
            }
        }
        Ok(())
    }

    fn buffer(&mut self, bytes: &[u8]) {
        self.object(None);
        self.out.push(b'B');
        self.varint(bytes.len() as u64);
        self.out.extend(bytes);
    }

    /// The decimal digits as 64-bit parts, the lowest first.
    fn bigint(&mut self, text: &str) -> Option<()> {
        let digits = text.strip_prefix('-').unwrap_or(text);
        // The time grows with the square of the length.
        if digits.is_empty() || digits.len() > 10_000 {
            return None;
        }
        let mut parts: Vec<u64> = Vec::new();
        for digit in digits.chars() {
            let mut carry = u128::from(digit.to_digit(10)?);
            for part in &mut parts {
                let next = u128::from(*part) * 10 + carry;
                *part = next as u64;
                carry = next >> 64;
            }
            if carry > 0 {
                parts.push(carry as u64);
            }
        }
        let negative = text.starts_with('-') && !parts.is_empty();
        self.out.push(b'Z');
        self.varint((parts.len() as u64 * 8) << 1 | u64::from(negative));
        self.out
            .extend(parts.iter().flat_map(|part| part.to_le_bytes()));
        Some(())
    }
}

#[derive(Clone, Debug)]
enum Val {
    Undefined,
    Null,
    Bool(bool),
    Num(f64),
    Big(String),
    Str(String),
    /// A string with a lone surrogate: its UTF-16 code units (the tag `utf16`).
    Str16(Vec<u16>),
    Node(usize),
}

#[derive(Debug)]
enum Node {
    /// Objects (plain, null-prototype, primitive wrappers): own enumerable keys in `Object.keys` order.
    Object(Vec<(String, Val)>),
    /// `None` is a hole.
    Array(Vec<Option<Val>>),
    Map(Vec<(Val, Val)>),
    Set(Vec<Val>),
    Date(f64),
    RegExp(String, String),
    Error(String, String),
    Buffer(Vec<u8>),
    View(&'static str, Vec<u8>),
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
    version: u32,
    nodes: Vec<Node>,
    /// V8's object ids, in the order the deserializer hands them out → nodes.
    ids: Vec<usize>,
    depth: usize,
}

impl Reader<'_> {
    fn byte(&mut self) -> Result<u8, Error> {
        let b = *self.b.get(self.at).ok_or(Error::Corrupt("cut short"))?;
        self.at += 1;
        Ok(b)
    }

    fn take(&mut self, n: u64) -> Result<&[u8], Error> {
        let n = usize::try_from(n).map_err(|_| Error::Corrupt("length"))?;
        let end = self.at.checked_add(n).filter(|e| *e <= self.b.len());
        let end = end.ok_or(Error::Corrupt("cut short"))?;
        let s = &self.b[self.at..end];
        self.at = end;
        Ok(s)
    }

    fn varint(&mut self) -> Result<u64, Error> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            v |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(Error::Corrupt("varint too long"))
    }

    fn double(&mut self) -> Result<f64, Error> {
        let b = self.take(8)?;
        Ok(f64::from_le_bytes(b.try_into().expect("8 bytes")))
    }

    /// The next tag, past padding.
    fn tag(&mut self) -> Result<u8, Error> {
        loop {
            match self.byte()? {
                0 => continue,
                t => return Ok(t),
            }
        }
    }

    fn peek_tag(&self) -> Option<u8> {
        self.b[self.at..].iter().copied().find(|b| *b != 0)
    }

    fn node(&mut self, n: Node) -> usize {
        self.nodes.push(n);
        self.ids.push(self.nodes.len() - 1);
        self.nodes.len() - 1
    }

    fn value(&mut self) -> Result<Val, Error> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Error::Unsupported(format!(
                "nesting deeper than {MAX_DEPTH} levels"
            )));
        }
        let v = self.value_inner();
        self.depth -= 1;
        let v = v?;
        // A buffer followed by a view is the view (V8's ReadObject).
        match v {
            Val::Node(i)
                if matches!(self.nodes[i], Node::Buffer(_)) && self.peek_tag() == Some(b'V') =>
            {
                self.tag()?;
                self.view(i)
            }
            v => Ok(v),
        }
    }

    fn value_inner(&mut self) -> Result<Val, Error> {
        let mut t = self.tag()?;
        // an object count to verify (the deserializer skips it)
        while t == b'?' {
            self.varint()?;
            t = self.tag()?;
        }
        Ok(match t {
            b'_' => Val::Undefined,
            b'0' => Val::Null,
            b'T' => Val::Bool(true),
            b'F' => Val::Bool(false),
            b'I' => {
                let z = self.varint()? as u32;
                Val::Num(f64::from(((z >> 1) as i32) ^ -((z & 1) as i32)))
            }
            b'U' => Val::Num(self.varint()? as u32 as f64),
            b'N' => Val::Num(self.double()?),
            b'Z' => Val::Big(self.bigint()?),
            t @ (b'"' | b'c' | b'S') => self.string_body(t)?,
            b'^' => {
                let id = usize::try_from(self.varint()?).map_err(|_| Error::Corrupt("ref"))?;
                Val::Node(
                    *self
                        .ids
                        .get(id)
                        .ok_or(Error::Corrupt("unknown object id"))?,
                )
            }
            b'o' => {
                let i = self.node(Node::Object(vec![]));
                let props = self.props(b'{')?;
                self.nodes[i] = Node::Object(props);
                Val::Node(i)
            }
            b'A' => self.dense()?,
            b'a' => self.sparse()?,
            b'D' => {
                let ms = self.double()?;
                Val::Node(self.node(Node::Date(ms)))
            }
            b'y' | b'x' => Val::Node(self.node(Node::Object(vec![]))),
            b'n' => {
                self.double()?;
                Val::Node(self.node(Node::Object(vec![])))
            }
            b'z' => {
                self.bigint()?;
                Val::Node(self.node(Node::Object(vec![])))
            }
            b's' => {
                let i = self.node(Node::Object(vec![]));
                let s = self.string()?;
                // Object.keys of a String object: one key per UTF-16 unit (halves of a pair are lone)
                let props = s
                    .encode_utf16()
                    .enumerate()
                    .map(|(n, u)| {
                        let c = String::from_utf16(&[u]).map_or(Val::Str16(vec![u]), Val::Str);
                        (n.to_string(), c)
                    })
                    .collect();
                self.nodes[i] = Node::Object(props);
                Val::Node(i)
            }
            b'R' => {
                let i = self.node(Node::RegExp(String::new(), String::new()));
                let source = self.string()?;
                let flags = regexp_flags(self.varint()?);
                self.nodes[i] = Node::RegExp(source, flags);
                Val::Node(i)
            }
            b';' => {
                let i = self.node(Node::Map(vec![]));
                let mut entries = vec![];
                while self.peek_tag() != Some(b':') {
                    let k = self.value()?;
                    let v = self.value()?;
                    entries.push((k, v));
                }
                self.tag()?;
                self.varint()?;
                self.nodes[i] = Node::Map(entries);
                Val::Node(i)
            }
            b'\'' => {
                let i = self.node(Node::Set(vec![]));
                let mut items = vec![];
                while self.peek_tag() != Some(b',') {
                    items.push(self.value()?);
                }
                self.tag()?;
                self.varint()?;
                self.nodes[i] = Node::Set(items);
                Val::Node(i)
            }
            b'B' => {
                let n = self.varint()?;
                let bytes = self.take(n)?.to_vec();
                Val::Node(self.node(Node::Buffer(bytes)))
            }
            b'~' => {
                let n = self.varint()?;
                self.varint()?;
                let bytes = self.take(n)?.to_vec();
                Val::Node(self.node(Node::Buffer(bytes)))
            }
            b'r' => self.error()?,
            b'\\' => return Err(Error::Unsupported("a host object (a stored stub)".into())),
            b'u' | b'p' | b't' | b'w' | b'm' => {
                return Err(Error::Unsupported("a shared or transferred object".into()));
            }
            _ => return Err(Error::Corrupt("unknown tag")),
        })
    }

    fn string_body(&mut self, t: u8) -> Result<Val, Error> {
        let n = self.varint()?;
        let b = self.take(n)?;
        match t {
            b'"' => Ok(Val::Str(b.iter().map(|c| char::from(*c)).collect())),
            b'S' => String::from_utf8(b.to_vec())
                .map(Val::Str)
                .map_err(|_| Error::Corrupt("bad UTF-8")),
            _ => {
                if b.len() % 2 != 0 {
                    return Err(Error::Corrupt("odd two-byte string"));
                }
                let pairs = b.chunks_exact(2);
                let units: Vec<u16> = pairs.map(|c| u16::from_le_bytes([c[0], c[1]])).collect();
                Ok(String::from_utf16(&units).map_or(Val::Str16(units), Val::Str))
            }
        }
    }

    /// A value that must be a string (V8's ReadString).
    fn string(&mut self) -> Result<String, Error> {
        match self.value()? {
            Val::Str(s) => Ok(s),
            Val::Str16(_) => Err(Error::Unsupported(
                "a message, a pattern or a String object with a lone surrogate".into(),
            )),
            _ => Err(Error::Corrupt("a string expected")),
        }
    }

    fn bigint(&mut self) -> Result<String, Error> {
        let bitfield = self.varint()?;
        let negative = bitfield & 1 == 1;
        let digits = self.take(bitfield >> 1)?;
        let mut s = decimal(digits);
        if negative && s != "0" {
            s.insert(0, '-');
        }
        Ok(s)
    }

    /// Properties up to `end`, then its count (objects).
    fn props(&mut self, end: u8) -> Result<Vec<(String, Val)>, Error> {
        let mut props = vec![];
        while self.peek_tag() != Some(end) {
            let k = self.key()?;
            let v = self.value()?;
            props.push((k, v));
        }
        self.tag()?;
        self.varint()?;
        Ok(order_keys(props))
    }

    fn key(&mut self) -> Result<String, Error> {
        match self.value()? {
            Val::Str(s) => Ok(s),
            Val::Num(n) => Ok(js_number(n)),
            Val::Str16(_) => Err(Error::Unsupported(
                "a property key with a lone surrogate".into(),
            )),
            _ => Err(Error::Corrupt("a key is not a string or a number")),
        }
    }

    fn dense(&mut self) -> Result<Val, Error> {
        let i = self.node(Node::Array(vec![]));
        let len = self.varint()?;
        if len > MAX_ARRAY {
            return Err(Error::Unsupported(format!("an array of {len} elements")));
        }
        let mut items = Vec::with_capacity(len as usize);
        for _ in 0..len {
            if self.peek_tag() == Some(b'-') {
                self.tag()?;
                items.push(None);
            } else {
                items.push(Some(self.value()?));
            }
        }
        // Properties past the elements are not shown.
        while self.peek_tag() != Some(b'$') {
            self.key()?;
            self.value()?;
        }
        self.tag()?;
        self.varint()?;
        self.varint()?;
        self.nodes[i] = Node::Array(items);
        Ok(Val::Node(i))
    }

    fn sparse(&mut self) -> Result<Val, Error> {
        let i = self.node(Node::Array(vec![]));
        let len = self.varint()?;
        if len > MAX_ARRAY {
            return Err(Error::Unsupported(format!("an array of {len} elements")));
        }
        let mut items = vec![None; len as usize];
        while self.peek_tag() != Some(b'@') {
            let k = self.key()?;
            let v = self.value()?;
            if let Some(slot) = k
                .parse::<usize>()
                .ok()
                .filter(|n| n.to_string() == k)
                .and_then(|n| items.get_mut(n))
            {
                *slot = Some(v);
            }
        }
        self.tag()?;
        self.varint()?;
        self.varint()?;
        self.nodes[i] = Node::Array(items);
        Ok(Val::Node(i))
    }

    fn view(&mut self, buffer: usize) -> Result<Val, Error> {
        let sub = self.byte()?;
        let offset = self.varint()?;
        let len = self.varint()?;
        if self.version >= 14 {
            self.varint()?;
        }
        let name = match sub {
            b'b' => "Int8Array",
            b'B' => "Uint8Array",
            b'C' => "Uint8ClampedArray",
            b'w' => "Int16Array",
            b'W' => "Uint16Array",
            b'd' => "Int32Array",
            b'D' => "Uint32Array",
            b'f' => "Float32Array",
            b'F' => "Float64Array",
            b'q' => "BigInt64Array",
            b'Q' => "BigUint64Array",
            b'?' => "DataView",
            b'h' => return Err(Error::Unsupported("a Float16Array".into())),
            _ => return Err(Error::Corrupt("unknown view")),
        };
        let Node::Buffer(b) = &self.nodes[buffer] else {
            return Err(Error::Corrupt("a view without a buffer"));
        };
        let (offset, len) = (offset as usize, len as usize);
        let bytes = offset
            .checked_add(len)
            .and_then(|end| b.get(offset..end))
            .ok_or(Error::Corrupt("a view past its buffer"))?
            .to_vec();
        Ok(Val::Node(self.node(Node::View(name, bytes))))
    }

    fn error(&mut self) -> Result<Val, Error> {
        let i = self.node(Node::Error(String::new(), String::new()));
        let mut name = "Error";
        let mut message = String::new();
        loop {
            match self.byte()? {
                b'E' => name = "EvalError",
                b'R' => name = "RangeError",
                b'F' => name = "ReferenceError",
                b'S' => name = "SyntaxError",
                b'T' => name = "TypeError",
                b'U' => name = "URIError",
                b'm' => message = self.string()?,
                b's' => {
                    self.string()?;
                }
                b'c' => {
                    self.value()?;
                }
                b'.' => break,
                _ => return Err(Error::Corrupt("unknown error tag")),
            }
        }
        self.nodes[i] = Node::Error(name.into(), message);
        Ok(Val::Node(i))
    }
}

/// `RegExp.prototype.flags` from V8's flag bits.
fn regexp_flags(bits: u64) -> String {
    FLAGS
        .iter()
        .filter(|(bit, _)| bits & (1 << bit) != 0)
        .map(|(_, c)| *c)
        .collect()
}

/// Little-endian magnitude bytes → decimal.
fn decimal(le: &[u8]) -> String {
    let mut limbs: Vec<u32> = le
        .chunks(4)
        .map(|c| {
            let mut w = [0u8; 4];
            w[..c.len()].copy_from_slice(c);
            u32::from_le_bytes(w)
        })
        .collect();
    let mut parts = vec![];
    while limbs.iter().any(|l| *l != 0) {
        let mut rem = 0u64;
        for l in limbs.iter_mut().rev() {
            let cur = (rem << 32) | u64::from(*l);
            *l = (cur / 1_000_000_000) as u32;
            rem = cur % 1_000_000_000;
        }
        parts.push(rem);
    }
    let Some((last, rest)) = parts.split_last() else {
        return "0".into();
    };
    let mut s = last.to_string();
    for p in rest.iter().rev() {
        s.push_str(&format!("{p:09}"));
    }
    s
}

/// A number as JS writes a property key: integers without a fraction.
fn js_number(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 1e21 {
        format!("{}", n as i128)
    } else {
        format!("{n}")
    }
}

/// `Object.keys` order: array indices ascending, then the rest as written.
fn order_keys(props: Vec<(String, Val)>) -> Vec<(String, Val)> {
    let index = |k: &str| {
        k.parse::<u32>()
            .ok()
            .filter(|n| *n != u32::MAX && n.to_string() == k)
    };
    let (mut idx, rest): (Vec<_>, Vec<_>) =
        props.into_iter().partition(|(k, _)| index(k).is_some());
    idx.sort_by_key(|(k, _)| index(k));
    idx.extend(rest);
    idx
}

/// The JSON of a graph. A container that is met twice gets an id, and is a `ref` after that.
struct Encoder<'a> {
    nodes: &'a [Node],
    seen: HashMap<usize, u32>,
    ids: HashMap<usize, u64>,
    next: u64,
}

impl<'a> Encoder<'a> {
    fn new(nodes: &'a [Node]) -> Self {
        Self {
            nodes,
            seen: HashMap::new(),
            ids: HashMap::new(),
            next: 0,
        }
    }

    fn encode(mut self, root: &Val) -> Value {
        self.count(root);
        self.enc(root)
    }

    fn container(&self, v: &Val) -> Option<usize> {
        match v {
            Val::Node(i)
                if matches!(
                    self.nodes[*i],
                    Node::Object(_) | Node::Array(_) | Node::Map(_) | Node::Set(_)
                ) =>
            {
                Some(*i)
            }
            _ => None,
        }
    }

    fn count(&mut self, v: &Val) {
        let Some(i) = self.container(v) else { return };
        let n = self.seen.entry(i).or_insert(0);
        *n += 1;
        if *n > 1 {
            return;
        }
        let nodes = self.nodes;
        match &nodes[i] {
            Node::Map(e) => e.iter().for_each(|(k, x)| {
                self.count(k);
                self.count(x);
            }),
            Node::Set(s) => s.iter().for_each(|x| self.count(x)),
            Node::Array(a) => a.iter().flatten().for_each(|x| self.count(x)),
            Node::Object(o) => o.iter().for_each(|(_, x)| self.count(x)),
            _ => {}
        }
    }

    fn enc(&mut self, v: &Val) -> Value {
        match v {
            Val::Undefined => json!({"$": "undefined"}),
            Val::Null => Value::Null,
            Val::Bool(b) => Value::Bool(*b),
            Val::Str(s) => Value::String(s.clone()),
            Val::Str16(u) => {
                let bytes: Vec<u8> = u.iter().flat_map(|c| c.to_le_bytes()).collect();
                json!({"$": "utf16", "v": BASE64.encode(bytes)})
            }
            Val::Big(s) => json!({"$": "bigint", "v": s}),
            Val::Num(n) => number(*n),
            Val::Node(i) => self.node(*i),
        }
    }

    fn node(&mut self, i: usize) -> Value {
        let nodes = self.nodes;
        let b64 = |b: &[u8]| BASE64.encode(b);
        match &nodes[i] {
            Node::Date(ms) => {
                return json!({"$": "date", "v": if ms.is_finite() { number(*ms) } else { Value::Null }});
            }
            Node::RegExp(source, flags) => {
                return json!({"$": "regexp", "source": source, "flags": flags});
            }
            Node::Error(name, message) => {
                return json!({"$": "error", "name": name, "message": message});
            }
            Node::Buffer(b) => return json!({"$": "arraybuffer", "v": b64(b)}),
            Node::View(name, b) => return json!({"$": name, "v": b64(b)}),
            _ => {}
        }
        if let Some(id) = self.ids.get(&i) {
            return json!({"$": "ref", "id": id});
        }
        let shared = self.seen.get(&i).copied().unwrap_or(0) > 1;
        let id = shared.then(|| {
            let id = self.next;
            self.next += 1;
            self.ids.insert(i, id);
            id
        });
        let tag = |t: &str, v: Value| {
            let mut m = Map::new();
            m.insert("$".into(), json!(t));
            if let Some(id) = id {
                m.insert("id".into(), json!(id));
            }
            m.insert("v".into(), v);
            Value::Object(m)
        };
        match &nodes[i] {
            Node::Map(e) => {
                let v: Vec<Value> = e
                    .iter()
                    .map(|(k, x)| json!([self.enc(k), self.enc(x)]))
                    .collect();
                tag("map", Value::Array(v))
            }
            Node::Set(s) => {
                let v: Vec<Value> = s.iter().map(|x| self.enc(x)).collect();
                tag("set", Value::Array(v))
            }
            Node::Array(a) => {
                let v: Vec<_> = a
                    .iter()
                    .map(|x| x.as_ref().map_or(Value::Null, |x| self.enc(x)))
                    .collect();
                if shared {
                    tag("array", Value::Array(v))
                } else {
                    Value::Array(v)
                }
            }
            Node::Object(o) => {
                let dollar = o.iter().any(|(k, _)| k == "$");
                let mut m = Map::new();
                for (k, x) in o {
                    let x = self.enc(x);
                    m.insert(k.clone(), x);
                }
                if shared || dollar {
                    tag("object", Value::Object(m))
                } else {
                    Value::Object(m)
                }
            }
            _ => unreachable!("leaves returned above"),
        }
    }
}

/// A number of JavaScript as JSON.
fn number(n: f64) -> Value {
    if n.is_nan() {
        json!({"$": "number", "v": "NaN"})
    } else if n.is_infinite() {
        json!({"$": "number", "v": if n > 0.0 { "Infinity" } else { "-Infinity" }})
    } else if n == 0.0 && n.is_sign_negative() {
        json!({"$": "number", "v": "-0"})
    } else if n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_992.0 {
        Value::Number(Number::from(n as i64))
    } else {
        Number::from_f64(n).map_or(Value::Null, Value::Number)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_goes_to_bytes_and_back() {
        for text in [
            "null",
            "true",
            "0",
            "-1",
            "1.5",
            "2147483648",
            "9007199254740991",
            "1e300",
            r#""a\u0000b""#,
            r#""é""#,
            r#""Zoë 日本 😀""#,
            "[]",
            "[1,[2,null],{}]",
            r#"{"1":"one","a":{"b":[true]}}"#,
            r#"{"$":"undefined"}"#,
            r#"{"$":"number","v":"NaN"}"#,
            r#"{"$":"number","v":"-0"}"#,
            r#"{"$":"bigint","v":"0"}"#,
            r#"{"$":"bigint","v":"-123456789012345678901234567890"}"#,
            r#"{"$":"utf16","v":"ANg="}"#,
            r#"{"$":"date","v":1767258000000}"#,
            r#"{"$":"date","v":null}"#,
            r#"{"$":"regexp","source":"a+","flags":"gi"}"#,
            r#"{"$":"error","name":"TypeError","message":"no"}"#,
            r#"{"$":"arraybuffer","v":"AP8="}"#,
            r#"{"$":"Uint16Array","v":"AP8BAg=="}"#,
            r#"{"$":"map","v":[["a",1],[{"b":2},{"$":"set","v":[1,"x"]}]]}"#,
            r#"{"$":"object","v":{"$":"date","x":1}}"#,
            r#"{"$":"object","id":0,"v":{"me":{"$":"ref","id":0}}}"#,
            r#"[{"$":"Uint8Array","v":"AQ=="},{"$":"array","id":0,"v":[1]},{"$":"ref","id":0}]"#,
        ] {
            let value: Value = serde_json::from_str(text).unwrap();
            let bytes = from_json(&value).unwrap();
            assert_eq!(to_json(&bytes).unwrap(), value, "{text}: {bytes:?}");
        }
    }

    #[test]
    fn what_is_no_value_is_refused() {
        for text in [
            "9007199254740993",
            r#"{"$":1}"#,
            r#"{"$":"nothing"}"#,
            r#"{"$":"ref","id":0}"#,
            r#"{"$":"bigint","v":"1x"}"#,
            r#"{"$":"Uint16Array","v":"AA=="}"#,
            r#"{"$":"map","v":[[1]]}"#,
        ] {
            let value: Value = serde_json::from_str(text).unwrap();
            assert!(matches!(from_json(&value), Err(Error::Json(_))), "{text}");
        }
        let deep = "[".repeat(MAX_DEPTH + 1) + &"]".repeat(MAX_DEPTH + 1);
        assert!(from_json(&serde_json::from_str(&deep).unwrap()).is_err());
        // Each part of a value, and each byte changed, is an error or a value, no panic.
        let whole = from_json(&json!({"a": [1, "日", {"$": "Uint8Array", "v": "AQ=="}]})).unwrap();
        for at in 0..whole.len() {
            assert!(to_json(&whole[..at]).is_err());
            for byte in 0..=255 {
                let mut changed = whole.clone();
                changed[at] = byte;
                let _ = to_json(&changed);
            }
        }
    }

    #[test]
    fn bytes_that_no_json_can_have_are_refused() {
        let unsupported = |bytes: &[u8]| matches!(to_json(bytes), Err(Error::Unsupported(_)));
        // A stub, a Float16Array, an old wire version, and a key with half of a pair.
        assert!(unsupported(b"\xff\x0f\\\x00"));
        assert!(unsupported(b"\xff\x0fB\x02\x00\x00Vh\x00\x02\x00"));
        assert!(unsupported(b"\xff\x0aI\x02"));
        assert!(unsupported(b"\xff\x0fo\x63\x02\x00\xd8I\x02{\x01"));
        let mut deep = b"\xff\x0f".to_vec();
        deep.extend([b'A', 1].repeat(MAX_DEPTH + 50));
        assert!(unsupported(&deep));
        // Nothing, an unknown tag, a reference to nothing, and a byte too many.
        for bytes in [
            &b""[..],
            b"\xff\x0f\x01",
            b"\xff\x0f\x5e\x05",
            b"\xff\x0fT0",
        ] {
            assert!(
                matches!(to_json(bytes), Err(Error::Corrupt(_))),
                "{bytes:?}"
            );
        }
        // Counts of objects are stepped over, however many there are.
        let mut counts = b"\xff\x0f".to_vec();
        counts.extend([b'?', 1].repeat(100_000));
        counts.push(b'T');
        assert_eq!(to_json(&counts).unwrap(), json!(true));
        // V8 lists the keys of a String object by halves of a pair.
        assert_eq!(
            to_json(b"\xff\x0fsc\x04\x3d\xd8\x00\xde").unwrap(),
            json!({"0": {"$": "utf16", "v": "Pdg="}, "1": {"$": "utf16", "v": "AN4="}})
        );
    }

    #[test]
    fn text_of_long_ago_is_json_with_its_dollars_named() {
        assert_eq!(
            text_to_json(r#"{"a":[1,{"$":"x"}],"b":null}"#).unwrap(),
            json!({"a": [1, {"$": "object", "v": {"$": "x"}}], "b": null})
        );
        assert_eq!(text_to_json("\"s\"").unwrap(), json!("s"));
        assert!(text_to_json("{").is_err());
    }
}
