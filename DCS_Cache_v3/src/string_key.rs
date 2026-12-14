//! Versioned Unicode White_Space trim; case and Unicode composition are identity.
pub fn whitespace(c: char) -> bool {
    matches!(c,'\u{0009}'..='\u{000d}'|'\u{0020}'|'\u{0085}'|'\u{00a0}'|'\u{1680}'|'\u{2000}'..='\u{200a}'|'\u{2028}'|'\u{2029}'|'\u{202f}'|'\u{205f}'|'\u{3000}')
}
pub fn normalized(value: &str) -> Result<&str, String> {
    let value = value.trim_matches(whitespace);
    if value.is_empty() || value.len() > 512 {
        return Err("string key must contain1..512 UTF-8 bytes after trimming".into());
    }
    Ok(value)
}
pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let value = <String as serde::Deserialize>::deserialize(d)?;
    normalized(&value)
        .map(str::to_owned)
        .map_err(serde::de::Error::custom)
}
// Fixed, charged source storage avoids unaccounted per-row heap allocations.
#[derive(Clone)]
pub struct SourceKey {
    bytes: [u8; 512],
    length: u16,
}
impl SourceKey {
    pub fn new(value: &str) -> Result<Self, String> {
        let value = normalized(value)?;
        let mut key = Self {
            bytes: [0; 512],
            length: value.len() as u16,
        };
        key.bytes[..value.len()].copy_from_slice(value.as_bytes());
        Ok(key)
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes[..self.length as usize]
    }
}
impl<'de> serde::Deserialize<'de> for SourceKey {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = <String as serde::Deserialize>::deserialize(d)?;
        Self::new(&value).map_err(serde::de::Error::custom)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shared_trim_is_exact_and_bounds_are_measured_after_normalization() {
        for c in [
            9, 10, 11, 12, 13, 32, 133, 160, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8199,
            8200, 8201, 8202, 8232, 8233, 8239, 8287, 12288,
        ]
        .map(|n| char::from_u32(n).unwrap())
        {
            assert_eq!(normalized(&format!("{c}Alice{c}")).unwrap(), "Alice");
        }
        assert_ne!(normalized("Alice").unwrap(), normalized("alice").unwrap());
        assert_ne!(normalized("é").unwrap(), normalized("e\u{0301}").unwrap());
        assert_eq!(normalized("\u{feff}A").unwrap(), "\u{feff}A");
        assert!(SourceKey::new(&format!("\r{}\n", "é".repeat(256))).is_ok());
        for value in [
            "".to_owned(),
            " \r\n".into(),
            "a".repeat(513),
            "é".repeat(257),
        ] {
            assert!(SourceKey::new(&value).is_err());
        }
    }
}
