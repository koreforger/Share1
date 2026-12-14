use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Deserialize, Serialize)]
pub struct AccessRule {
    pub subject: String,
    pub token_sha256: String,
    pub roles: Vec<String>,
    pub datasets: Vec<u32>,
}
#[derive(Clone)]
pub struct Principal {
    pub subject: String,
    pub roles: Vec<String>,
    pub datasets: Vec<u32>,
}
impl Principal {
    pub fn has(&self, role: &str) -> bool {
        self.roles.iter().any(|r| r == role || r == "administrator")
    }
    pub fn dataset(&self, id: u32) -> bool {
        self.datasets.contains(&id)
    }
}
fn same(a: &str, b: &str) -> bool {
    let mut difference = a.len() ^ b.len();
    for (i, x) in a.bytes().enumerate() {
        difference |= (x ^ b.as_bytes().get(i).copied().unwrap_or(0)) as usize;
    }
    difference == 0
}
pub fn authenticate(state: &crate::api::AppState, headers: &HeaderMap) -> Option<Principal> {
    let token = headers
        .get("authorization")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));
    if let Some(token) = token {
        if state.admin_token.as_deref().is_some_and(|t| same(t, token)) {
            return Some(Principal {
                subject: "administrator".into(),
                roles: vec!["administrator".into()],
                datasets: crate::contracts::DATASETS.iter().map(|d| d.id).collect(),
            });
        }
        for (role, configured) in [
            ("reader", &state.runtime.options.reader_token),
            ("dataset_writer", &state.runtime.options.writer_token),
            ("replication", &state.runtime.options.replication_token),
        ] {
            if configured.as_deref().is_some_and(|t| same(t, token)) {
                let roles = if role == "dataset_writer" {
                    vec!["reader".into(), role.into()]
                } else {
                    vec![role.into()]
                };
                return Some(Principal {
                    subject: role.into(),
                    roles,
                    datasets: crate::contracts::DATASETS.iter().map(|d| d.id).collect(),
                });
            }
        }
        let hash = hex::encode(Sha256::digest(token.as_bytes()));
        if let Some(rule) = state
            .runtime
            .options
            .access_rules
            .iter()
            .find(|r| same(&r.token_sha256, &hash))
        {
            return Some(Principal {
                subject: rule.subject.clone(),
                roles: rule.roles.clone(),
                datasets: rule.datasets.clone(),
            });
        }
        return None;
    }
    if state.runtime.options.reader_token.is_none() && state.runtime.options.access_rules.is_empty()
    {
        Some(Principal {
            subject: "anonymous-local-reader".into(),
            roles: vec!["reader".into()],
            datasets: crate::contracts::DATASETS.iter().map(|d| d.id).collect(),
        })
    } else {
        None
    }
}
