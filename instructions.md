cargo new streamer-build --bin --name streamer
Copy-Item .\streamer.rs .\streamer-build\src\main.rs
cd streamer-build
cargo add anyhow blake3 fs2 indicatif serde_json
cargo add clap serde --features clap/derive,serde/derive
cargo build --release --config 'profile.release.opt-level="s"' --config 'profile.release.lto=true' --config 'profile.release.strip=true'
