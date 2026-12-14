use std::{
    fs::File,
    io::{BufReader, Read},
    path::Path,
};

/// Bound parser scratch allocations before serde sees a malformed source token.
/// All current scalar representations fit well below these lexical limits.
pub(crate) struct TokenGuard<R> {
    inner: R,
    string_bytes: Option<usize>,
    escaped: bool,
    number_bytes: usize,
    deadline: Option<std::time::Instant>,
}
impl<R> TokenGuard<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self {
            inner,
            string_bytes: None,
            escaped: false,
            number_bytes: 0,
            deadline: None,
        }
    }
    pub(crate) fn with_deadline(inner: R, deadline: Option<std::time::Instant>) -> Self {
        let mut reader = Self::new(inner);
        reader.deadline = deadline;
        reader
    }
}
impl<R: Read> Read for TokenGuard<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.check_deadline()?;
        let length = self.inner.read(buffer)?;
        self.check_deadline()?;
        for byte in &buffer[..length] {
            if let Some(count) = self.string_bytes.as_mut() {
                *count += 1;
                if *count > 65536 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "source string token exceeds64KiB",
                    ));
                }
                if self.escaped {
                    self.escaped = false;
                } else if *byte == b'\\' {
                    self.escaped = true;
                } else if *byte == b'"' {
                    self.string_bytes = None;
                }
                continue;
            }
            if self.number_bytes > 0
                && matches!(*byte, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
            {
                self.number_bytes += 1;
                if self.number_bytes > 128 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "source number token exceeds128 bytes",
                    ));
                }
                continue;
            }
            self.number_bytes = 0;
            if *byte == b'"' {
                self.string_bytes = Some(1);
                self.escaped = false;
            } else if matches!(*byte, b'-' | b'0'..=b'9') {
                self.number_bytes = 1;
            }
        }
        Ok(length)
    }
}
impl<R> TokenGuard<R> {
    fn check_deadline(&self) -> std::io::Result<()> {
        if self
            .deadline
            .is_some_and(|d| std::time::Instant::now() >= d)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "dataset source deadline exceeded",
            ));
        }
        Ok(())
    }
}
pub fn read_rows<T: serde::de::DeserializeOwned>(
    path: &Path,
    budget: usize,
) -> Result<Vec<T>, String> {
    read_rows_with_deadline(path, budget, None)
}
pub(crate) fn read_rows_with_deadline<T: serde::de::DeserializeOwned>(
    path: &Path,
    budget: usize,
    deadline: Option<std::time::Instant>,
) -> Result<Vec<T>, String> {
    struct Rows<T> {
        limit: usize,
        marker: std::marker::PhantomData<T>,
    }
    impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for Rows<T> {
        type Value = Vec<T>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a bounded row array")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut rows: A,
        ) -> Result<Self::Value, A::Error> {
            let mut values = Vec::new();
            while let Some(row) = rows.next_element()? {
                if values.len() >= self.limit {
                    return Err(serde::de::Error::custom("source row budget exceeded"));
                }
                if values.len() == values.capacity() {
                    let capacity = values
                        .capacity()
                        .saturating_mul(2)
                        .max(4096)
                        .min(self.limit);
                    values
                        .try_reserve_exact(capacity - values.len())
                        .map_err(|_| serde::de::Error::custom("source allocation failed"))?;
                }
                values.push(row);
            }
            Ok(values)
        }
    }
    let file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut de = serde_json::Deserializer::from_reader(BufReader::new(TokenGuard::with_deadline(
        file, deadline,
    )));
    let limit = budget / std::mem::size_of::<T>().max(1);
    let values = serde::Deserializer::deserialize_seq(
        &mut de,
        Rows {
            limit,
            marker: std::marker::PhantomData,
        },
    )
    .map_err(|e| {
        if deadline.is_some_and(|d| std::time::Instant::now() >= d) {
            return "dataset source deadline exceeded".to_owned();
        }
        format!(
            "{}: source decode failed at line {}, column {} (invalid data or allocation budget)",
            path.display(),
            e.line(),
            e.column()
        )
    })?;
    de.end().map_err(|_| "unexpected source trailing bytes")?;
    if deadline.is_some_and(|d| std::time::Instant::now() >= d) {
        return Err("dataset source deadline exceeded".into());
    }
    Ok(values)
}
pub fn push_budget<T>(
    rows: &mut Vec<T>,
    row: T,
    used: &mut usize,
    budget: usize,
) -> Result<(), String> {
    if rows.len() == rows.capacity() {
        let element_bytes = std::mem::size_of::<T>().max(1);
        let available = budget.saturating_sub(*used) / element_bytes;
        let requested = rows
            .capacity()
            .saturating_mul(2)
            .max(4096)
            .saturating_sub(rows.capacity());
        let extra_records = requested.min(available);
        if extra_records == 0 {
            return Err("source allocation budget exceeded".into());
        }
        let next = rows
            .capacity()
            .checked_add(extra_records)
            .ok_or("source size overflow")?;
        let extra = (next - rows.capacity())
            .checked_mul(std::mem::size_of::<T>())
            .ok_or("source size overflow")?;
        if used.saturating_add(extra) > budget {
            return Err("source allocation budget exceeded".into());
        }
        rows.try_reserve_exact(next - rows.len())
            .map_err(|_| "source allocation failed")?;
        *used += extra;
    }
    rows.push(row);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wide_keys_fit_small_budgets_without_an_unbounded_minimum_chunk() {
        let mut rows = Vec::new();
        let mut used = 0;
        push_budget(
            &mut rows,
            crate::string_key::SourceKey::new("Alice").unwrap(),
            &mut used,
            1024,
        )
        .unwrap();
        assert!(used <= 1024);
        assert_eq!(rows.len(), 1);
        assert!(
            push_budget(
                &mut rows,
                crate::string_key::SourceKey::new("Bob").unwrap(),
                &mut used,
                1024
            )
            .is_err()
        );
    }
    #[test]
    fn source_deadline_checks_before_and_after_read_and_never_returns_late_bytes() {
        use std::time::{Duration, Instant};
        struct Never;
        impl Read for Never {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                panic!("expired deadline must not start I/O")
            }
        }
        let mut guard =
            TokenGuard::with_deadline(Never, Some(Instant::now() - Duration::from_secs(1)));
        assert_eq!(
            guard.read(&mut [0; 1]).unwrap_err().kind(),
            std::io::ErrorKind::TimedOut
        );
        struct Until(Instant);
        impl Read for Until {
            fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
                std::thread::sleep(self.0.saturating_duration_since(Instant::now()));
                bytes[0] = b'1';
                Ok(1)
            }
        }
        let deadline = Instant::now() + Duration::from_millis(10);
        let mut guard = TokenGuard::with_deadline(Until(deadline), Some(deadline));
        assert_eq!(
            guard.read(&mut [0; 1]).unwrap_err().kind(),
            std::io::ErrorKind::TimedOut
        );
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("rows.json");
        std::fs::write(&path, b"[1,2,3]").unwrap();
        assert!(
            read_rows_with_deadline::<i64>(
                &path,
                65536,
                Some(Instant::now() - Duration::from_secs(1))
            )
            .is_err()
        );
        assert_eq!(
            read_rows_with_deadline::<i64>(
                &path,
                65536,
                Some(Instant::now() + Duration::from_secs(1))
            )
            .unwrap(),
            vec![1, 2, 3]
        );
    }
    #[test]
    fn lexical_guard_bounds_scratch_and_preserves_escaped_chunk_boundaries() {
        struct Chunks {
            input: std::io::Cursor<Vec<u8>>,
            size: usize,
        }
        impl Read for Chunks {
            fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
                let length = bytes.len().min(self.size);
                self.input.read(&mut bytes[..length])
            }
        }
        let expected = serde_json::json!({"escaped":"a\\\"bλ","numbers":[1e-4,-9223372036854775808_i64],"bools":[true,false]});
        let data = serde_json::to_vec(&expected).unwrap();
        for size in [1, 2, 7, 4096] {
            let actual: serde_json::Value = serde_json::from_reader(TokenGuard::new(Chunks {
                input: std::io::Cursor::new(data.clone()),
                size,
            }))
            .unwrap();
            assert_eq!(actual, expected);
        }
        let mut allowed = TokenGuard::new(std::io::Cursor::new(
            format!("\"{}\"", "x".repeat(65534)).into_bytes(),
        ));
        assert!(allowed.read_to_end(&mut Vec::new()).is_ok());
        for bytes in [
            format!("\"{}\"", "x".repeat(65535)).into_bytes(),
            "1".repeat(129).into_bytes(),
        ] {
            let mut guarded = TokenGuard::new(std::io::Cursor::new(bytes));
            assert_eq!(
                guarded.read_to_end(&mut Vec::new()).unwrap_err().kind(),
                std::io::ErrorKind::InvalidData
            );
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.json");
        std::fs::write(&path, format!("[\"{}\"]", "private-marker".repeat(6000))).unwrap();
        let error = read_rows::<i64>(&path, 1024).unwrap_err();
        assert!(!error.contains("private-marker"));
    }
}
