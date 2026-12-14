//! Flat fixed-map extraction buffers. Values never allocate one retained object
//! per row; keys and encoded values share the source allocation budget.
use crate::contracts::FixedValue;

pub struct FixedMapRows {
    dataset: u32,
    stride: usize,
    pub(crate) keys: Vec<i64>,
    pub(crate) values: Vec<u8>,
}
impl FixedMapRows {
    pub fn new(dataset: u32) -> Result<Self, String> {
        let descriptor = crate::contracts::dataset(dataset)
            .filter(|d| d.kind == "fixed_map")
            .ok_or("dataset has no fixed-map binding")?;
        Ok(Self {
            dataset,
            stride: descriptor.value_stride as usize,
            keys: Vec::new(),
            values: Vec::new(),
        })
    }
    pub fn dataset(&self) -> u32 {
        self.dataset
    }
    pub fn stride(&self) -> usize {
        self.stride
    }
    pub fn len(&self) -> usize {
        self.keys.len()
    }
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
    pub(crate) fn capacity_bytes(&self) -> usize {
        self.keys.capacity() * 8 + self.values.capacity()
    }
    pub fn push(
        &mut self,
        key: i64,
        value: &FixedValue,
        used: &mut usize,
        budget: usize,
    ) -> Result<(), String> {
        if !crate::contracts::value_matches(self.dataset, value)
            || value.encoded_size() != self.stride
        {
            return Err("source value does not match its dataset".into());
        }
        value.validate()?;
        if self.keys.len() == self.keys.capacity() {
            let row_bytes = 8usize
                .checked_add(self.stride)
                .ok_or("source size overflow")?;
            let available = budget.saturating_sub(*used) / row_bytes;
            let next = self
                .keys
                .capacity()
                .saturating_mul(2)
                .max(4096)
                .min(self.keys.capacity().saturating_add(available));
            if next <= self.keys.capacity() {
                return Err("source allocation budget exceeded".into());
            }
            let values_capacity = next
                .checked_mul(self.stride)
                .ok_or("source size overflow")?;
            let before = self.capacity_bytes();
            self.keys
                .try_reserve_exact(next - self.keys.len())
                .map_err(|_| "source allocation failed")?;
            self.values
                .try_reserve_exact(values_capacity - self.values.len())
                .map_err(|_| "source allocation failed")?;
            *used = used
                .checked_add(self.capacity_bytes() - before)
                .ok_or("source size overflow")?;
            if *used > budget {
                return Err("source allocation budget exceeded".into());
            }
        }
        self.keys.push(key);
        value.write_to(&mut self.values);
        Ok(())
    }
}

pub fn read_rows(
    path: &std::path::Path,
    dataset: u32,
    budget: usize,
) -> Result<FixedMapRows, String> {
    read_rows_with_deadline(path, dataset, budget, None)
}
pub(crate) fn read_rows_with_deadline(
    path: &std::path::Path,
    dataset: u32,
    budget: usize,
    deadline: Option<std::time::Instant>,
) -> Result<FixedMapRows, String> {
    struct RowSeed(u32);
    impl<'de> serde::de::DeserializeSeed<'de> for RowSeed {
        type Value = (i64, FixedValue);
        fn deserialize<D: serde::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            crate::contracts::decode_source_row(self.0, deserializer)
        }
    }
    struct Rows {
        dataset: u32,
        budget: usize,
    }
    impl<'de> serde::de::Visitor<'de> for Rows {
        type Value = FixedMapRows;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a bounded fixed-map source array")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut source: A,
        ) -> Result<Self::Value, A::Error> {
            let mut rows = FixedMapRows::new(self.dataset).map_err(serde::de::Error::custom)?;
            let mut used = 0;
            while let Some((key, value)) = source.next_element_seed(RowSeed(self.dataset))? {
                rows.push(key, &value, &mut used, self.budget)
                    .map_err(serde::de::Error::custom)?;
            }
            Ok(rows)
        }
    }
    let file = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut decoder = serde_json::Deserializer::from_reader(std::io::BufReader::new(
        crate::source::TokenGuard::with_deadline(file, deadline),
    ));
    let rows=serde::Deserializer::deserialize_seq(&mut decoder,Rows{dataset,budget}).map_err(|e|if deadline.is_some_and(|d|std::time::Instant::now()>=d){"dataset source deadline exceeded".to_owned()}else{format!("{}: source decode failed at line {}, column {} (invalid data or allocation budget)",path.display(),e.line(),e.column())})?;
    decoder
        .end()
        .map_err(|_| "unexpected source trailing bytes")?;
    if deadline.is_some_and(|d| std::time::Instant::now() >= d) {
        return Err("dataset source deadline exceeded".into());
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn value(profile: i32) -> FixedValue {
        FixedValue::PaymentFrequencyValue(crate::contracts::PaymentFrequencyValue {
            profile,
            nid: i64::MAX,
            exception_code: 0,
            payments_in_window: 12,
            session_guid: uuid::Uuid::nil(),
        })
    }
    #[test]
    fn flat_map_budget_and_sort_preserve_each_values_key() {
        let mut rows = FixedMapRows::new(3).unwrap();
        let mut used = 0;
        let budget = 3 * (8 + 36);
        for (key, profile) in [(i64::MAX, 1), (i64::MIN, 2), (0, 3)] {
            rows.push(key, &value(profile), &mut used, budget).unwrap();
        }
        assert_eq!(used, budget);
        assert_eq!(rows.capacity_bytes(), budget);
        assert!(rows.push(4, &value(4), &mut used, budget).is_err());
        assert_eq!(rows.len(), 3);
        let directory = tempfile::tempdir().unwrap();
        let snapshot = crate::source_build::build(
            directory.path(),
            3,
            1,
            1,
            crate::store::SourceRows::FixedMap(rows),
            crate::store::DuplicatePolicy::Reject,
        )
        .unwrap();
        for (key, profile) in [(i64::MAX, 1), (i64::MIN, 2), (0, 3)] {
            let decoded = snapshot.fixed_value(snapshot.find(key).unwrap()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap()["profile"], profile);
        }
        assert!(snapshot.fixed_value(usize::MAX).is_err());
    }
    #[test]
    fn map_source_is_typed_bounded_and_errors_do_not_echo_values() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("map.json");
        let row = serde_json::json!({"account_number":1,"value":crate::contracts::PaymentFrequencyValue{profile:1,nid:2,exception_code:0,payments_in_window:3,session_guid:uuid::Uuid::nil()}});
        std::fs::write(
            &path,
            serde_json::to_vec(&vec![row.clone(), row.clone()]).unwrap(),
        )
        .unwrap();
        assert_eq!(read_rows(&path, 3, 88).unwrap().len(), 2);
        assert!(read_rows(&path, 3, 87).is_err());
        let mut malformed = row;
        malformed["value"]["nid"] = serde_json::json!("private-source-marker");
        std::fs::write(&path, serde_json::to_vec(&vec![malformed]).unwrap()).unwrap();
        let error = read_rows(&path, 3, 1024).err().unwrap();
        assert!(!error.contains("private-source-marker"));
        std::fs::write(&path, "[] trailing").unwrap();
        assert!(read_rows(&path, 3, 1024).is_err());
    }
}
