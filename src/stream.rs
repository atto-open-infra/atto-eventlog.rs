//! Stream identity. Text key "42" and integer key 42 are different streams.

/// Bytes in one name or text key.
pub const MAX_NAME: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Key {
    Int(i64),
    Text(String),
}

/// A name is empty or too long.
#[derive(Debug, PartialEq, Eq)]
pub struct InvalidStream;

/// One logical actor's stream. The host must authenticate the tenant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamId {
    tenant: String,
    namespace: String,
    actor_type: String,
    key: Key,
}

impl StreamId {
    pub fn new(
        tenant: &str,
        namespace: &str,
        actor_type: &str,
        key: Key,
    ) -> Result<Self, InvalidStream> {
        let ok = |s: &str| !s.is_empty() && s.len() <= MAX_NAME;
        let key_ok = match &key {
            Key::Int(_) => true,
            Key::Text(s) => ok(s),
        };
        if !(ok(tenant) && ok(namespace) && ok(actor_type) && key_ok) {
            return Err(InvalidStream);
        }
        Ok(Self {
            tenant: tenant.into(),
            namespace: namespace.into(),
            actor_type: actor_type.into(),
            key,
        })
    }

    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Length-prefixed parts, so no two identities share an encoding.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![1];
        for part in [&self.tenant, &self.namespace, &self.actor_type] {
            put(&mut out, part.as_bytes());
        }
        match &self.key {
            Key::Int(n) => {
                out.push(0);
                out.extend(n.to_be_bytes());
            }
            Key::Text(s) => {
                out.push(1);
                put(&mut out, s.as_bytes());
            }
        }
        out
    }

    /// Read exactly what `encode` writes. Anything else is `None`.
    /// The encodings of all streams of a tenant begin with this, and no others do.
    pub(crate) fn prefix(tenant: &str) -> Vec<u8> {
        let mut out = vec![1];
        put(&mut out, tenant.as_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut rest = bytes.strip_prefix(&[1])?;
        let mut names = [""; 3];
        for name in &mut names {
            *name = text(&mut rest)?;
        }
        let (tag, mut rest) = rest.split_first()?;
        let key = match tag {
            0 => Key::Int(i64::from_be_bytes(take(&mut rest, 8)?.try_into().ok()?)),
            1 => Key::Text(text(&mut rest)?.into()),
            _ => return None,
        };
        let stream = Self::new(names[0], names[1], names[2], key).ok()?;
        rest.is_empty().then_some(stream)
    }
}

fn take<'a>(rest: &mut &'a [u8], length: usize) -> Option<&'a [u8]> {
    let (taken, after) = rest.split_at_checked(length)?;
    *rest = after;
    Some(taken)
}

fn text<'a>(rest: &mut &'a [u8]) -> Option<&'a str> {
    let length = u32::from_be_bytes(take(rest, 4)?.try_into().ok()?);
    std::str::from_utf8(take(rest, length as usize)?).ok()
}

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u32).to_be_bytes());
    out.extend(bytes);
}
