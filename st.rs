use anyhow::{bail, ensure, Context, Result};
use clap::{ArgAction, Parser, Subcommand};
use fs2::FileExt;
use indicatif::{ProgressBar, ProgressStyle};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    path::{Component, Path, PathBuf},
    thread,
    time::Duration,
};

const BLOCK: usize = 256 * 1024;
const STATE: &str = ".streamer-state";

#[derive(Parser)]
#[command(
    version,
    about = "Resumable one-way folder mirror over TCP (Wi-Fi or Bluetooth PAN)"
)]
struct Cli {
    #[command(flatten)]
    settings: Settings,
    #[command(subcommand)]
    command: Command,
}

#[derive(Parser, Clone, Debug)]
struct Settings {
    /// Transfer and hashing buffer size in bytes.
    #[arg(long, global = true, default_value_t = BLOCK as u32, value_parser = clap::value_parser!(u32).range(1..))]
    buffer_size: u32,
    /// Maximum JSON control-message size in bytes (set high enough on both peers).
    #[arg(long, global = true, default_value_t = 64 * 1024 * 1024, value_parser = clap::value_parser!(u32).range(1..))]
    max_message_size: u32,
    /// Connection timeout per resolved address, in milliseconds.
    #[arg(long, global = true, default_value_t = 10000, value_parser = clap::value_parser!(u64).range(1..))]
    connect_timeout_ms: u64,
    /// Socket read timeout in milliseconds; 0 disables it.
    #[arg(long, global = true, default_value_t = 120000)]
    read_timeout_ms: u64,
    /// Socket write timeout in milliseconds; 0 disables it.
    #[arg(long, global = true, default_value_t = 120000)]
    write_timeout_ms: u64,
    /// Disable TCP packet coalescing; accepts true or false.
    #[arg(long, global = true, default_value_t = true, action = ArgAction::Set)]
    tcp_nodelay: bool,
    /// Reserved state subdirectory name; use the same name on both peers.
    #[arg(long, global = true, default_value = STATE, value_parser = parse_state_name)]
    state_name: String,
    /// Reuse partial files on the receiver; accepts true or false.
    #[arg(long, global = true, default_value_t = true, action = ArgAction::Set)]
    resume: bool,
    /// Remove obsolete partials after a successful receive.
    #[arg(long, global = true, default_value_t = true, action = ArgAction::Set)]
    cleanup_partials: bool,
    /// Show the progress bar; accepts true or false.
    #[arg(long, global = true, default_value_t = true, action = ArgAction::Set)]
    progress: bool,
    /// Progress refresh interval in milliseconds.
    #[arg(long, global = true, default_value_t = 150, value_parser = clap::value_parser!(u64).range(1..))]
    progress_tick_ms: u64,
    /// Indicatif progress-bar template.
    #[arg(
        long,
        global = true,
        default_value = "{spinner} [{bar:30.cyan/blue}] {bytes}/{total_bytes} {bytes_per_sec} ETA {eta} {msg}"
    )]
    progress_template: String,
}

impl Default for Settings {
    fn default() -> Self {
        Self::parse_from(["streamer"])
    }
}

fn parse_state_name(value: &str) -> std::result::Result<String, String> {
    if value.eq_ignore_ascii_case(STATE) {
        return Ok(value.to_owned());
    }
    if value.contains('/') {
        return Err("state name must be a single directory name".into());
    }
    validate_path(value, "").map_err(|e| e.to_string())?;
    Ok(value.to_owned())
}

fn parse_token(value: &str) -> std::result::Result<String, String> {
    if value.len() < 16 {
        return Err("token must contain at least 16 bytes".into());
    }
    Ok(value.to_owned())
}

/// Socket plus local runtime options; settings are never sourced from the environment.
struct Connection {
    socket: TcpStream,
    settings: Settings,
}

impl std::ops::Deref for Connection {
    type Target = TcpStream;
    fn deref(&self) -> &TcpStream {
        &self.socket
    }
}
impl std::ops::DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut TcpStream {
        &mut self.socket
    }
}

#[derive(Subcommand)]
enum Command {
    /// Receive into a folder. Keep running for subsequent transfers.
    Receive {
        folder: PathBuf,
        #[arg(long, default_value = "0.0.0.0:7878")]
        bind: String,
        /// Shared secret (at least 16 bytes); required on both peers.
        #[arg(long, value_parser = parse_token)]
        token: String,
        /// Permit removal of destination entries absent from the source.
        #[arg(long)]
        allow_delete: bool,
        /// Exit after one successful mirror.
        #[arg(long)]
        once: bool,
    },
    /// Send a snapshot of a folder to a receiver.
    Send {
        folder: PathBuf,
        /// Receiver IP:port, including its Bluetooth PAN IP when using Bluetooth.
        #[arg(long)]
        to: String,
        /// Shared secret (at least 16 bytes); required on both peers.
        #[arg(long, value_parser = parse_token)]
        token: String,
        /// Delete destination extras (also requires --allow-delete on receiver).
        #[arg(long)]
        delete: bool,
        /// Retry count after the first attempt; 0 retries forever.
        #[arg(long, default_value_t = 0)]
        retries: u32,
        /// Stop after the first failed attempt (overrides --retries).
        #[arg(long)]
        no_retry: bool,
        /// Initial retry delay in milliseconds, doubling to the maximum.
        #[arg(long, default_value_t = 2000, value_parser = clap::value_parser!(u64).range(1..))]
        retry_delay_ms: u64,
        /// Maximum retry delay in milliseconds.
        #[arg(long, default_value_t = 32000, value_parser = clap::value_parser!(u64).range(1..))]
        retry_max_delay_ms: u64,
        /// Repeat successful snapshots at this interval in seconds.
        #[arg(long)]
        watch: Option<u64>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Entry {
    path: String,
    /// None denotes a directory.
    hash: Option<String>,
    size: u64,
}

#[derive(Serialize, Deserialize)]
struct Hello {
    version: u8,
    token: String,
    delete: bool,
    #[serde(default = "default_state_name")]
    state_name: String,
}

fn default_state_name() -> String {
    STATE.to_owned()
}

#[derive(Serialize, Deserialize)]
enum Reply {
    Ok,
    Error(String),
    Need { offset: u64, prefix: String },
}

fn main() -> Result<()> {
    let Cli { settings, command } = Cli::parse();
    // Validate the template before opening sockets or modifying the destination.
    ProgressStyle::with_template(&settings.progress_template)?;
    match command {
        Command::Receive {
            folder,
            bind,
            token,
            allow_delete,
            once,
        } => {
            fs::create_dir_all(&folder)?;
            ensure!(
                !fs::symlink_metadata(&folder)?.file_type().is_symlink(),
                "destination cannot be a symlink"
            );
            let root = fs::canonicalize(folder)?;
            let state = root.join(&settings.state_name);
            safe_directory(&root, Path::new(&settings.state_name))?;
            // Keep the destination lock stable even when --state-name changes.
            safe_directory(&root, Path::new(STATE))?;
            let lock_path = root.join(STATE).join("lock");
            reject_link(&lock_path)?;
            let lock = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(lock_path)?;
            lock.try_lock_exclusive()
                .context("another receiver is using this folder")?;
            let listener = TcpListener::bind(&bind)?;
            let bar = progress(0, &settings)?;
            bar.set_message(format!("Listening on {}", listener.local_addr()?));
            for stream in listener.incoming() {
                let result = stream.map_err(Into::into).and_then(|stream| {
                    let mut stream = configure(stream, &settings)?;
                    receive(&mut stream, &root, &state, &token, allow_delete, &bar)
                });
                match result {
                    Ok(()) if once => {
                        bar.finish_with_message("Complete");
                        break;
                    }
                    Ok(()) => bar.set_message("Complete; waiting"),
                    Err(e) => {
                        bar.set_message(format!("Waiting: {e:#}"));
                    }
                }
            }
        }
        Command::Send {
            folder,
            to,
            token,
            delete,
            retries,
            no_retry,
            retry_delay_ms,
            retry_max_delay_ms,
            watch,
        } => {
            ensure!(
                retry_delay_ms <= retry_max_delay_ms,
                "--retry-delay-ms must not exceed --retry-max-delay-ms"
            );
            let root = fs::canonicalize(folder)?;
            ensure!(root.is_dir(), "source must be a directory");
            ensure!(watch != Some(0), "--watch must be greater than zero");
            let bar = progress(0, &settings)?;
            loop {
                bar.set_message("Scanning and hashing");
                let entries = scan(&root, &settings)?;
                let total = entries.iter().map(|e| e.size).sum();
                bar.set_length(total);
                let mut failures = 0u32;
                loop {
                    bar.set_position(0);
                    match send(&root, &to, &token, delete, &entries, &bar, &settings) {
                        Ok(()) => break,
                        Err(e) => {
                            failures = failures.saturating_add(1);
                            if no_retry || (retries != 0 && failures > retries) {
                                return Err(e);
                            }
                            let delay = retry_delay_ms
                                .saturating_mul(1u64 << failures.saturating_sub(1).min(63))
                                .min(retry_max_delay_ms);
                            bar.set_message(format!("Retry in {delay}ms: {e:#}"));
                            thread::sleep(Duration::from_millis(delay));
                        }
                    }
                }
                if let Some(seconds) = watch {
                    bar.set_message("Complete; watching");
                    thread::sleep(Duration::from_secs(seconds));
                } else {
                    bar.finish_with_message("Complete");
                    break;
                }
            }
        }
    }
    Ok(())
}

fn progress(total: u64, settings: &Settings) -> Result<ProgressBar> {
    let bar = if settings.progress {
        ProgressBar::new(total)
    } else {
        ProgressBar::hidden()
    };
    bar.set_style(ProgressStyle::with_template(&settings.progress_template)?);
    bar.enable_steady_tick(Duration::from_millis(settings.progress_tick_ms));
    Ok(bar)
}

fn configure(socket: TcpStream, settings: &Settings) -> Result<Connection> {
    fn timeout(ms: u64) -> Option<Duration> {
        if ms == 0 {
            None
        } else {
            Some(Duration::from_millis(ms))
        }
    }
    socket.set_nodelay(settings.tcp_nodelay)?;
    socket.set_read_timeout(timeout(settings.read_timeout_ms))?;
    socket.set_write_timeout(timeout(settings.write_timeout_ms))?;
    Ok(Connection {
        socket,
        settings: settings.clone(),
    })
}

fn write_msg<T: Serialize>(stream: &mut Connection, value: &T) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    ensure!(
        bytes.len() <= stream.settings.max_message_size as usize,
        "protocol message exceeds --max-message-size"
    );
    stream.write_all(&(bytes.len() as u32).to_be_bytes())?;
    stream.write_all(&bytes)?;
    Ok(())
}

fn read_msg<T: DeserializeOwned>(stream: &mut Connection) -> Result<T> {
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    ensure!(
        size <= stream.settings.max_message_size as usize,
        "protocol message exceeds --max-message-size"
    );
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn expect_ok(stream: &mut Connection) -> Result<()> {
    match read_msg(stream)? {
        Reply::Ok => Ok(()),
        Reply::Error(e) => bail!("receiver: {e}"),
        _ => bail!("unexpected protocol response"),
    }
}

fn hash_file(path: &Path, limit: u64, buffer_size: u32) -> Result<String> {
    let mut input = File::open(path)?.take(limit);
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0; buffer_size as usize];
    loop {
        let n = input.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
    }
    Ok(hasher.finalize().to_hex().to_string())
}

fn scan(root: &Path, settings: &Settings) -> Result<Vec<Entry>> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<Entry>, settings: &Settings) -> Result<()> {
        for item in fs::read_dir(dir)? {
            let item = item?;
            let path = item.path();
            let relative = path.strip_prefix(root)?;
            if is_state_path(relative, settings) {
                continue;
            }
            let name = relative
                .to_str()
                .context("filenames must be valid UTF-8")?
                .replace('\\', "/");
            validate_path(&name, &settings.state_name)?;
            let meta = fs::symlink_metadata(&path)?;
            ensure!(
                !meta.file_type().is_symlink(),
                "symlinks are unsupported: {}",
                path.display()
            );
            if meta.is_dir() {
                out.push(Entry {
                    path: name,
                    hash: None,
                    size: 0,
                });
                walk(root, &path, out, settings)?;
            } else {
                ensure!(
                    meta.is_file(),
                    "special files are unsupported: {}",
                    path.display()
                );
                out.push(Entry {
                    path: name,
                    hash: Some(hash_file(&path, u64::MAX, settings.buffer_size)?),
                    size: meta.len(),
                });
            }
        }
        Ok(())
    }
    let mut entries = Vec::new();
    walk(root, root, &mut entries, settings)?;
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(entries)
}

fn validate_path(value: &str, state_name: &str) -> Result<()> {
    ensure!(
        !value.is_empty() && !value.contains('\\'),
        "invalid relative path"
    );
    for part in value.split('/') {
        ensure!(
            !part.is_empty() && part != "." && part != "..",
            "invalid path component"
        );
        ensure!(
            !part.eq_ignore_ascii_case(state_name) && !part.eq_ignore_ascii_case(STATE),
            "reserved state directory"
        );
        ensure!(
            !part
                .chars()
                .any(|c| c.is_control() || "<>:\"|?*".contains(c))
                && !part.ends_with(['.', ' ']),
            "nonportable filename"
        );
        let stem = part.split('.').next().unwrap().to_ascii_uppercase();
        ensure!(
            !matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
                && !(stem.len() == 4
                    && (stem.starts_with("COM") || stem.starts_with("LPT"))
                    && matches!(stem.as_bytes()[3], b'1'..=b'9')),
            "reserved filename"
        );
    }
    ensure!(
        Path::new(value)
            .components()
            .all(|c| matches!(c, Component::Normal(_))),
        "invalid relative path"
    );
    Ok(())
}

fn reject_link(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => ensure!(
            !meta.file_type().is_symlink(),
            "symlink forbidden: {}",
            path.display()
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

fn safe_directory(root: &Path, relative: &Path) -> Result<()> {
    let mut current = root.to_path_buf();
    for component in relative.components() {
        ensure!(
            matches!(component, Component::Normal(_)),
            "invalid directory"
        );
        current.push(component);
        reject_link(&current)?;
        if !current.exists() {
            fs::create_dir(&current)?;
        }
        ensure!(
            current.is_dir(),
            "file/directory conflict: {}",
            current.display()
        );
    }
    Ok(())
}

fn send(
    root: &Path,
    address: &str,
    token: &str,
    delete: bool,
    entries: &[Entry],
    bar: &ProgressBar,
    settings: &Settings,
) -> Result<()> {
    let mut stream = None;
    for address in address.to_socket_addrs()? {
        if let Ok(s) =
            TcpStream::connect_timeout(&address, Duration::from_millis(settings.connect_timeout_ms))
        {
            stream = Some(s);
            break;
        }
    }
    let mut stream = configure(stream.context("cannot connect to receiver")?, settings)?;
    write_msg(
        &mut stream,
        &Hello {
            version: 1,
            token: token.into(),
            delete,
            state_name: settings.state_name.clone(),
        },
    )?;
    expect_ok(&mut stream)?;
    write_msg(&mut stream, &entries)?;
    expect_ok(&mut stream)?;
    let mut buffer = vec![0; settings.buffer_size as usize];
    for entry in entries.iter().filter(|e| e.hash.is_some()) {
        bar.set_message(entry.path.clone());
        let offset = match read_msg(&mut stream)? {
            Reply::Need { offset, prefix } => {
                ensure!(offset <= entry.size, "invalid resume offset");
                let source = root.join(&entry.path);
                let valid = hash_file(&source, offset, settings.buffer_size)? == prefix;
                write_msg(&mut stream, &valid)?;
                if valid {
                    offset
                } else {
                    0
                }
            }
            Reply::Error(e) => bail!("receiver: {e}"),
            _ => bail!("unexpected response"),
        };
        bar.inc(offset);
        let mut source = File::open(root.join(&entry.path))?;
        source.seek(SeekFrom::Start(offset))?;
        let mut remaining = entry.size - offset;
        while remaining > 0 {
            let count = remaining.min(settings.buffer_size as u64) as usize;
            source
                .read_exact(&mut buffer[..count])
                .context("source changed during transfer; restart sender")?;
            stream.write_all(&buffer[..count])?;
            remaining -= count as u64;
            bar.inc(count as u64);
        }
        expect_ok(&mut stream)?;
    }
    expect_ok(&mut stream)
}

fn receive(
    stream: &mut Connection,
    root: &Path,
    state: &Path,
    token: &str,
    allow_delete: bool,
    bar: &ProgressBar,
) -> Result<()> {
    let hello: Hello = read_msg(stream)?;
    if hello.state_name != stream.settings.state_name {
        write_msg(
            stream,
            &Reply::Error("--state-name must match on both peers".into()),
        )?;
        bail!("state directory names do not match");
    }
    if hello.version != 1 || hello.token != token || (hello.delete && !allow_delete) {
        write_msg(
            stream,
            &Reply::Error("invalid version/token, or receiver does not allow deletion".into()),
        )?;
        bail!("handshake rejected");
    }
    write_msg(stream, &Reply::Ok)?;
    let entries: Vec<Entry> = read_msg(stream)?;
    let result = receive_entries(stream, root, state, &entries, hello.delete, bar);
    if let Err(e) = &result {
        let _ = write_msg(stream, &Reply::Error(format!("{e:#}")));
    }
    result
}

fn receive_entries(
    stream: &mut Connection,
    root: &Path,
    state: &Path,
    entries: &[Entry],
    delete: bool,
    bar: &ProgressBar,
) -> Result<()> {
    let settings = stream.settings.clone();
    let mut names = HashSet::new();
    let mut total = 0u64;
    for entry in entries {
        validate_path(&entry.path, &settings.state_name)?;
        ensure!(
            names.insert(entry.path.to_lowercase()),
            "duplicate or case-colliding path"
        );
        if let Some(hash) = &entry.hash {
            ensure!(
                hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid file hash"
            );
            total = total
                .checked_add(entry.size)
                .context("total size overflow")?;
        } else {
            ensure!(entry.size == 0, "invalid directory size");
        }
    }
    // Preflight all target paths before transferring anything.
    for entry in entries {
        let relative = Path::new(&entry.path);
        if let Some(parent) = relative.parent() {
            safe_directory(root, parent)?;
        }
        let target = root.join(relative);
        reject_link(&target)?;
        if entry.hash.is_none() {
            safe_directory(root, relative)?;
        } else {
            ensure!(!target.is_dir(), "file/directory conflict: {}", entry.path);
        }
    }
    bar.set_length(total);
    bar.set_position(0);
    write_msg(stream, &Reply::Ok)?;
    let mut buffer = vec![0; settings.buffer_size as usize];
    for entry in entries.iter().filter(|e| e.hash.is_some()) {
        bar.set_message(entry.path.clone());
        let target = root.join(&entry.path);
        let id = blake3::hash(entry.path.as_bytes()).to_hex().to_string();
        let part = state.join(format!("{id}-{}.part", entry.hash.as_ref().unwrap()));
        let backup = state.join(format!("{id}.backup"));
        reject_link(&part)?;
        reject_link(&backup)?;
        // A crash between the two rename operations must not lose the old file.
        if backup.exists() {
            if !target.exists() {
                fs::rename(&backup, &target)?;
            } else {
                fs::remove_file(&backup)?;
            }
        }
        let already_done = target.is_file()
            && fs::metadata(&target)?.len() == entry.size
            && hash_file(&target, u64::MAX, settings.buffer_size)? == *entry.hash.as_ref().unwrap();
        let offset = if already_done {
            entry.size
        } else if settings.resume && part.exists() {
            fs::metadata(&part)?.len().min(entry.size)
        } else {
            0
        };
        let prefix = if already_done {
            entry.hash.clone().unwrap()
        } else if settings.resume && part.exists() {
            hash_file(&part, offset, settings.buffer_size)?
        } else {
            blake3::hash(&[]).to_hex().to_string()
        };
        write_msg(stream, &Reply::Need { offset, prefix })?;
        let valid: bool = read_msg(stream)?;
        let offset = if valid { offset } else { 0 };
        bar.inc(offset);
        if already_done && valid {
            write_msg(stream, &Reply::Ok)?;
            continue;
        }
        let mut output = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&part)?;
        output.set_len(offset)?;
        output.seek(SeekFrom::Start(offset))?;
        let mut remaining = entry.size - offset;
        while remaining > 0 {
            let count = remaining.min(settings.buffer_size as u64) as usize;
            // Preserve even an incomplete network read for the next attempt.
            let count = stream.read(&mut buffer[..count])?;
            ensure!(count != 0, "connection closed; partial file retained");
            output.write_all(&buffer[..count])?;
            remaining -= count as u64;
            bar.inc(count as u64);
        }
        output.sync_all()?;
        drop(output);
        if hash_file(&part, u64::MAX, settings.buffer_size)? != *entry.hash.as_ref().unwrap() {
            fs::remove_file(&part)?;
            bail!("source changed or content verification failed: {}; restart sender if source changed", entry.path);
        }
        if target.exists() {
            fs::rename(&target, &backup)?;
        }
        if let Err(e) = fs::rename(&part, &target) {
            if backup.exists() {
                let _ = fs::rename(&backup, &target);
            }
            return Err(e.into());
        }
        if backup.exists() {
            fs::remove_file(&backup)?;
        }
        write_msg(stream, &Reply::Ok)?;
    }
    if delete {
        prune(
            root,
            root,
            &entries.iter().map(|e| path_key(&e.path)).collect(),
            &settings,
        )?;
    }
    // Remove obsolete partials only once the entire mirror succeeds.
    if settings.cleanup_partials {
        for item in fs::read_dir(state)? {
            let path = item?.path();
            if path.extension().is_some_and(|ext| ext == "part") {
                fs::remove_file(path)?;
            }
        }
    }
    write_msg(stream, &Reply::Ok)?;
    Ok(())
}

fn path_key(value: &str) -> String {
    if cfg!(windows) {
        value.to_lowercase()
    } else {
        value.to_owned()
    }
}

fn is_state_path(relative: &Path, settings: &Settings) -> bool {
    let Some(name) = relative.to_str() else {
        return false;
    };
    let name = path_key(name);
    name == path_key(STATE) || name == path_key(&settings.state_name)
}

fn prune(root: &Path, dir: &Path, keep: &HashSet<String>, settings: &Settings) -> Result<()> {
    for item in fs::read_dir(dir)? {
        let path = item?.path();
        let relative = path.strip_prefix(root)?;
        if is_state_path(relative, settings) {
            continue;
        }
        reject_link(&path)?;
        let name = relative
            .to_str()
            .context("destination filename is not UTF-8")?
            .replace('\\', "/");
        let name = path_key(&name);
        if path.is_dir() {
            prune(root, &path, keep, settings)?;
            if !keep.contains(&name) {
                fs::remove_dir(&path)?;
            }
        } else if !keep.contains(&name) {
            fs::remove_file(&path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_requires_token_and_accepts_all_runtime_settings() {
        for command in ["send", "receive"] {
            assert!(Cli::try_parse_from(["streamer", command, "folder"]).is_err());
        }
        let cli = Cli::try_parse_from([
            "streamer",
            "--buffer-size",
            "17",
            "send",
            "folder",
            "--to",
            "127.0.0.1:9999",
            "--token",
            "test-token-123456",
            "--max-message-size",
            "4096",
            "--connect-timeout-ms",
            "123",
            "--read-timeout-ms",
            "0",
            "--write-timeout-ms",
            "456",
            "--tcp-nodelay",
            "false",
            "--state-name",
            ".custom-state",
            "--resume",
            "false",
            "--cleanup-partials",
            "false",
            "--progress",
            "false",
            "--progress-tick-ms",
            "200",
            "--progress-template",
            "{bytes} {msg}",
            "--no-retry",
            "--retry-delay-ms",
            "5",
            "--retry-max-delay-ms",
            "10",
            "--retries",
            "3",
            "--watch",
            "7",
            "--delete",
        ])
        .unwrap();
        assert_eq!(cli.settings.buffer_size, 17);
        assert_eq!(cli.settings.max_message_size, 4096);
        assert_eq!(cli.settings.connect_timeout_ms, 123);
        assert_eq!(cli.settings.read_timeout_ms, 0);
        assert_eq!(cli.settings.write_timeout_ms, 456);
        assert!(!cli.settings.tcp_nodelay);
        assert_eq!(cli.settings.state_name, ".custom-state");
        assert!(!cli.settings.resume && !cli.settings.cleanup_partials && !cli.settings.progress);
        assert_eq!(cli.settings.progress_tick_ms, 200);
        assert_eq!(cli.settings.progress_template, "{bytes} {msg}");
        assert!(matches!(
            cli.command,
            Command::Send {
                no_retry: true,
                retry_delay_ms: 5,
                retry_max_delay_ms: 10,
                retries: 3,
                watch: Some(7),
                delete: true,
                ..
            }
        ));
        for args in [
            vec!["--buffer-size", "0"],
            vec!["--max-message-size", "0"],
            vec!["--connect-timeout-ms", "0"],
            vec!["--state-name", "../outside"],
            vec!["--state-name", "lock/inside"],
            vec!["--progress-tick-ms", "0"],
        ] {
            let mut argv = vec![
                "streamer",
                "receive",
                "folder",
                "--token",
                "test-token-123456",
            ];
            argv.extend(args);
            assert!(Cli::try_parse_from(argv).is_err());
        }
    }

    #[test]
    fn custom_transfer_settings_control_resume_and_cleanup() -> Result<()> {
        let temp = Sandbox::new();
        let source = temp.0.join("source");
        let dest = temp.0.join("dest");
        let settings = Settings {
            buffer_size: 17,
            max_message_size: 4096,
            state_name: ".custom-state".into(),
            resume: false,
            cleanup_partials: false,
            read_timeout_ms: 0,
            write_timeout_ms: 4567,
            tcp_nodelay: false,
            ..Settings::default()
        };
        let state = dest.join(&settings.state_name);
        fs::create_dir_all(source.join(&settings.state_name))?;
        fs::create_dir_all(&state)?;
        fs::write(
            source.join(&settings.state_name).join("excluded"),
            b"internal",
        )?;
        let data = vec![42u8; 1111];
        fs::write(source.join("a"), &data)?;
        fs::write(dest.join("extra"), b"remove")?;
        fs::write(state.join("obsolete.part"), b"keep partial")?;
        let entries = scan(&source, &settings)?;
        assert_eq!(entries.len(), 1);
        let id = blake3::hash(b"a").to_hex().to_string();
        let part = state.join(format!("{id}-{}.part", entries[0].hash.as_ref().unwrap()));
        fs::write(&part, &data[..123])?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let receive_root = dest.clone();
        let receive_state = state.clone();
        let receiver_settings = settings.clone();
        let worker = thread::spawn(move || -> Result<()> {
            let (socket, _) = listener.accept()?;
            let mut stream = configure(socket, &receiver_settings)?;
            assert!(!stream.nodelay()?);
            assert_eq!(stream.read_timeout()?, None);
            receive(
                &mut stream,
                &receive_root,
                &receive_state,
                "test-token-123456",
                true,
                &ProgressBar::hidden(),
            )
        });
        let sender_settings = Settings {
            buffer_size: 31,
            ..settings
        };
        let mut stream = configure(TcpStream::connect(address)?, &sender_settings)?;
        write_msg(
            &mut stream,
            &Hello {
                version: 1,
                token: "test-token-123456".into(),
                delete: true,
                state_name: sender_settings.state_name.clone(),
            },
        )?;
        expect_ok(&mut stream)?;
        write_msg(&mut stream, &entries)?;
        expect_ok(&mut stream)?;
        assert!(matches!(
            read_msg::<Reply>(&mut stream)?,
            Reply::Need { offset: 0, .. }
        ));
        write_msg(&mut stream, &true)?;
        for chunk in data.chunks(sender_settings.buffer_size as usize) {
            stream.write_all(chunk)?;
        }
        expect_ok(&mut stream)?;
        expect_ok(&mut stream)?;
        worker.join().unwrap()?;
        assert_eq!(fs::read(dest.join("a"))?, data);
        assert!(!dest.join("extra").exists());
        assert!(state.join("obsolete.part").exists());
        assert!(!part.exists());
        Ok(())
    }

    #[test]
    fn custom_message_limit_is_enforced() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let socket = TcpStream::connect(listener.local_addr()?)?;
        let (mut peer, _) = listener.accept()?;
        let settings = Settings {
            max_message_size: 8,
            ..Settings::default()
        };
        let mut stream = configure(socket, &settings)?;
        assert!(write_msg(&mut stream, &"a message over the limit").is_err());
        peer.write_all(&9u32.to_be_bytes())?;
        assert!(read_msg::<String>(&mut stream).is_err());
        Ok(())
    }

    struct Sandbox(PathBuf);
    impl Sandbox {
        fn new() -> Self {
            let nonce = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path =
                std::env::temp_dir().join(format!("streamer-test-{}-{nonce}", std::process::id()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Sandbox {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn interrupted_transfer_resumes_and_mirrors() -> Result<()> {
        let temp = Sandbox::new();
        let source = temp.0.join("source");
        let dest = temp.0.join("dest");
        fs::create_dir_all(source.join("empty/nested"))?;
        fs::create_dir_all(dest.join(STATE))?;
        let data: Vec<u8> = (0..BLOCK * 3 + 97).map(|n| (n % 251) as u8).collect();
        fs::write(source.join("binary.dat"), &data)?;
        fs::write(source.join("zero"), [])?;
        fs::write(dest.join("extra"), b"delete after success")?;
        fs::write(
            dest.join("binary.dat"),
            b"old version remains until verified",
        )?;
        let entries = scan(&source, &Settings::default())?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?.to_string();
        let receive_root = dest.clone();
        let worker = thread::spawn(move || -> Result<()> {
            let state = receive_root.join(STATE);
            let (stream, _) = listener.accept()?;
            let mut stream = configure(stream, &Settings::default())?;
            assert!(receive(
                &mut stream,
                &receive_root,
                &state,
                "test-token-123456",
                true,
                &ProgressBar::hidden()
            )
            .is_err());
            assert_eq!(
                fs::read(receive_root.join("binary.dat"))?,
                b"old version remains until verified"
            );
            assert!(receive_root.join("extra").exists());
            let partials: Vec<_> = fs::read_dir(&state)?.collect::<std::io::Result<_>>()?;
            assert_eq!(partials.len(), 1);
            assert_eq!(partials[0].metadata()?.len(), 12345);
            let (stream, _) = listener.accept()?;
            let mut stream = configure(stream, &Settings::default())?;
            receive(
                &mut stream,
                &receive_root,
                &state,
                "test-token-123456",
                true,
                &ProgressBar::hidden(),
            )
        });
        let mut stream = configure(TcpStream::connect(&address)?, &Settings::default())?;
        write_msg(
            &mut stream,
            &Hello {
                version: 1,
                token: "test-token-123456".into(),
                delete: true,
                state_name: STATE.into(),
            },
        )?;
        expect_ok(&mut stream)?;
        write_msg(&mut stream, &entries)?;
        expect_ok(&mut stream)?;
        let reply: Reply = read_msg(&mut stream)?;
        assert!(matches!(reply, Reply::Need { offset: 0, .. }));
        write_msg(&mut stream, &true)?;
        stream.write_all(&data[..12345])?;
        stream.shutdown(std::net::Shutdown::Write)?;
        let _: Reply = read_msg(&mut stream)?;
        drop(stream);
        send(
            &source,
            &address,
            "test-token-123456",
            true,
            &entries,
            &ProgressBar::hidden(),
            &Settings::default(),
        )?;
        worker.join().unwrap()?;
        assert_eq!(fs::read(dest.join("binary.dat"))?, data);
        assert_eq!(fs::metadata(dest.join("zero"))?.len(), 0);
        assert!(dest.join("empty/nested").is_dir());
        assert!(!dest.join("extra").exists());
        Ok(())
    }

    #[test]
    fn corrupt_partial_restarts_and_unchanged_files_skip() -> Result<()> {
        let temp = Sandbox::new();
        let source = temp.0.join("source");
        let dest = temp.0.join("dest");
        fs::create_dir_all(&source)?;
        fs::create_dir_all(dest.join(STATE))?;
        fs::write(source.join("a"), b"correct content")?;
        fs::write(source.join("b"), b"already here")?;
        fs::write(dest.join("b"), b"already here")?;
        let entries = scan(&source, &Settings::default())?;
        let id = blake3::hash(b"a").to_hex().to_string();
        fs::write(
            dest.join(STATE)
                .join(format!("{id}-{}.part", entries[0].hash.as_ref().unwrap())),
            b"wrong",
        )?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?.to_string();
        let receiver_root = dest.clone();
        let worker = thread::spawn(move || -> Result<()> {
            let (stream, _) = listener.accept()?;
            let mut stream = configure(stream, &Settings::default())?;
            receive(
                &mut stream,
                &receiver_root,
                &receiver_root.join(STATE),
                "test-token-123456",
                false,
                &ProgressBar::hidden(),
            )
        });
        send(
            &source,
            &address,
            "test-token-123456",
            false,
            &entries,
            &ProgressBar::hidden(),
            &Settings::default(),
        )?;
        worker.join().unwrap()?;
        assert_eq!(fs::read(dest.join("a"))?, b"correct content");
        assert_eq!(fs::read(dest.join("b"))?, b"already here");
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn prune_preserves_existing_windows_filename_case() -> Result<()> {
        let temp = Sandbox::new();
        fs::create_dir(temp.0.join("Movies"))?;
        fs::write(temp.0.join("Movies/Clip.bin"), b"keep")?;
        fs::write(temp.0.join("Movies/extra"), b"remove")?;
        prune(
            &temp.0,
            &temp.0,
            &HashSet::from([path_key("movies"), path_key("movies/clip.bin")]),
            &Settings::default(),
        )?;
        assert_eq!(fs::read(temp.0.join("Movies/Clip.bin"))?, b"keep");
        assert!(!temp.0.join("Movies/extra").exists());
        Ok(())
    }

    #[test]
    fn rejects_unsafe_paths() {
        for name in [
            "../x",
            "/x",
            "a/../b",
            "a\\b",
            "C:/x",
            "x:y",
            ".streamer-state/x",
            "A/CON.txt",
            "a/",
            "a.",
        ] {
            assert!(validate_path(name, STATE).is_err(), "{name}");
        }
        assert!(validate_path("films/hello world 🎬.mkv", STATE).is_ok());
    }
}
