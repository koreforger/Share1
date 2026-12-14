use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};

// Deliberately no Debug/Serialize implementation: configuration summaries must
// report presence, never format these values.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceSecrets {
    pub admin_token: Option<String>,
    pub reader_token: Option<String>,
    pub writer_token: Option<String>,
    pub replication_token: Option<String>,
    pub sql_connection: Option<String>,
}
impl ServiceSecrets {
    fn validate(&self) -> Result<(), String> {
        let tokens = [
            &self.admin_token,
            &self.reader_token,
            &self.writer_token,
            &self.replication_token,
        ];
        if tokens.iter().any(|token| {
            token.as_ref().is_some_and(|value| {
                value.trim().is_empty() || value.len() > 4096 || value.chars().any(char::is_control)
            })
        }) || self.sql_connection.as_ref().is_some_and(|value| {
            value.trim().is_empty() || value.len() > 16384 || value.contains('\0')
        }) {
            return Err("secret document contains an invalid credential".into());
        }
        if tokens.iter().all(|token| token.is_none()) && self.sql_connection.is_none() {
            return Err("secret document contains no credentials".into());
        }
        Ok(())
    }
}
fn decode_plain(plain: &[u8]) -> Result<ServiceSecrets, String> {
    if plain.len() < 40 || plain.len() > 16424 || &plain[..8] != b"DCSSEC1\0" {
        return Err("invalid protected secret envelope".into());
    }
    let payload = &plain[40..];
    if Sha256::digest(payload)[..] != plain[8..40] {
        return Err("protected secret integrity check failed".into());
    }
    let document: ServiceSecrets =
        serde_json::from_slice(payload).map_err(|_| "invalid protected secret document")?;
    document.validate()?;
    Ok(document)
}
pub fn load(path: Option<&Path>) -> Result<ServiceSecrets, String> {
    let Some(path) = path else {
        return Ok(ServiceSecrets::default());
    };
    #[cfg(windows)]
    if let Some(std::path::Component::Prefix(prefix)) = path.components().next()
        && !matches!(
            prefix.kind(),
            std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)
        )
    {
        return Err("protected secret file must use local disk storage".into());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| "protected secret file is unavailable")?
        .take(65537)
        .read_to_end(&mut bytes)
        .map_err(|_| "protected secret file could not be read")?;
    if bytes.len() > 65536 {
        return Err("protected secret file exceeds64KiB".into());
    }
    let text = std::str::from_utf8(&bytes).map_err(|_| "invalid protected secret encoding")?;
    let hex = text
        .trim()
        .strip_prefix("DCS-DPAPI-1:")
        .ok_or("unsupported protected secret format")?;
    let encrypted = hex::decode(hex).map_err(|_| "invalid protected secret encoding")?;
    if encrypted.is_empty() {
        return Err("empty protected secret data".into());
    }
    unprotect(&encrypted)
}
#[cfg(not(windows))]
fn unprotect(_encrypted: &[u8]) -> Result<ServiceSecrets, String> {
    Err("DPAPI secret files require Windows".into())
}
#[cfg(windows)]
fn unprotect(encrypted: &[u8]) -> Result<ServiceSecrets, String> {
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::Cryptography::{
            CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptUnprotectData,
        },
    };
    struct SensitiveBlob(CRYPT_INTEGER_BLOB);
    impl Drop for SensitiveBlob {
        fn drop(&mut self) {
            // SAFETY: DPAPI owns a buffer of cbData bytes and requires LocalFree.
            // Volatile clearing prevents elimination before releasing that buffer.
            unsafe {
                if !self.0.pbData.is_null() {
                    for offset in 0..self.0.cbData as usize {
                        std::ptr::write_volatile(self.0.pbData.add(offset), 0);
                    }
                    LocalFree(self.0.pbData.cast());
                }
            }
        }
    }
    let entropy = b"DCS_CACHE_SECRETS_V1";
    let input = CRYPT_INTEGER_BLOB {
        cbData: encrypted.len() as u32,
        pbData: encrypted.as_ptr() as *mut u8,
    };
    let extra = CRYPT_INTEGER_BLOB {
        cbData: entropy.len() as u32,
        pbData: entropy.as_ptr() as *mut u8,
    };
    let mut output = CRYPT_INTEGER_BLOB {
        cbData: 0,
        pbData: std::ptr::null_mut(),
    };
    // SAFETY: all input blobs remain alive; reserved/prompt/description are null,
    // UI is forbidden, and the returned allocation is owned by SensitiveBlob.
    let succeeded = unsafe {
        CryptUnprotectData(
            &input,
            std::ptr::null_mut(),
            &extra,
            std::ptr::null(),
            std::ptr::null(),
            CRYPTPROTECT_UI_FORBIDDEN,
            &mut output,
        )
    };
    if succeeded == 0 {
        return Err("DPAPI secret decryption failed".into());
    }
    let output = SensitiveBlob(output);
    if output.0.pbData.is_null() {
        return Err("DPAPI returned no secret data".into());
    }
    if output.0.cbData < 40 || output.0.cbData > 16424 {
        return Err("invalid protected secret envelope size".into());
    }
    // SAFETY: successful DPAPI returned cbData initialized bytes retained by output.
    let plain = unsafe { std::slice::from_raw_parts(output.0.pbData, output.0.cbData as usize) };
    decode_plain(plain)
}
#[cfg(test)]
mod tests {
    use super::*;
    fn envelope(payload: &[u8]) -> Vec<u8> {
        let mut plain = b"DCSSEC1\0".to_vec();
        plain.extend(Sha256::digest(payload));
        plain.extend(payload);
        plain
    }
    #[test]
    fn credentials_require_version_integrity_supported_fields_and_nonempty_values() {
        let plain = envelope(br#"{"reader_token":"synthetic"}"#);
        assert_eq!(
            decode_plain(&plain).unwrap().reader_token.as_deref(),
            Some("synthetic")
        );
        let mut tampered = plain;
        *tampered.last_mut().unwrap() ^= 1;
        assert!(decode_plain(&tampered).is_err());
        for payload in [
            br#"{}"#.as_slice(),
            br#"{"unknown":"synthetic"}"#,
            br#"{"admin_token":""}"#,
            br#"{"reader_token":"line\nbreak"}"#,
        ] {
            assert!(decode_plain(&envelope(payload)).is_err());
        }
        assert!(load(None).unwrap().sql_connection.is_none());
    }
}
