use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::transport;
use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    fs::{self, File, OpenOptions},
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom},
    sync::Mutex,
};
use url::Url;

pub const DEFAULT_MIN_SPLIT_SIZE: u64 = 20 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileAllocation {
    None,
    Prealloc,
}

/// Network controls shared by all HTTP(S) transfers in a download.
///
/// Proxy credentials belong in the proxy URI and are intentionally never
/// persisted by the daemon's job store.
#[derive(Debug, Clone, Default)]
pub struct NetworkOptions {
    pub all_proxy: Option<Url>,
    pub http_proxy: Option<Url>,
    pub https_proxy: Option<Url>,
    pub no_proxy: Vec<String>,
    pub user_agent: Option<String>,
    pub headers: Vec<String>,
    /// Explicit HTTP Basic credentials. They are never persisted by Fetch.
    pub http_user: Option<String>,
    pub http_password: Option<String>,
    /// Netscape cookie file loaded only when explicitly selected.
    pub cookie_file: Option<PathBuf>,
    /// Explicit `.netrc` file for per-host HTTP Basic credentials.
    pub netrc_path: Option<PathBuf>,
    /// Time allowed to establish a TCP/TLS connection before the request fails.
    pub connect_timeout_seconds: Option<u64>,
    pub timeout_seconds: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct DownloadRequest {
    pub sources: Vec<Url>,
    pub output: PathBuf,
    pub splits: usize,
    /// Minimum byte size for each scheduled range. Matches aria2's `-k` rule.
    pub min_split_size: u64,
    /// Maximum simultaneous range requests sent to one scheme/host/port.
    pub max_connections_per_server: usize,
    /// Aggregate maximum transfer rate for this download, in bytes per second.
    pub max_download_limit: Option<u64>,
    /// Apply an HTTP(S) `Last-Modified` timestamp to the completed destination.
    pub remote_time: bool,
    /// Replace an existing completed destination and discard stale partial state.
    pub allow_overwrite: bool,
    /// Use If-Modified-Since when the destination already exists and keep it on 304.
    pub conditional_get: bool,
    /// Choose `name.N.ext` instead of failing when a completed destination exists.
    pub auto_file_renaming: bool,
    /// Controls whether the staging file is pre-sized before transfer.
    pub file_allocation: FileAllocation,
    pub sha256: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DownloadResult {
    pub path: PathBuf,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ByteRange {
    start: u64,
    end: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResumeState {
    length: u64,
    sources: Vec<String>,
    #[serde(default)]
    validator: Option<String>,
    completed: Vec<ByteRange>,
}

#[derive(Clone)]
pub struct Downloader {
    client: reqwest::Client,
    cookies: Arc<Vec<StoredCookie>>,
    netrc: Arc<Vec<NetrcEntry>>,
}

impl Downloader {
    pub fn new() -> Self {
        Self::with_network(NetworkOptions::default()).expect("default network options are valid")
    }

    pub fn with_network(network: NetworkOptions) -> Result<Self> {
        // Do not inherit ambient proxy variables: proxy behavior must be
        // explicit and therefore visible in Fetch configuration/CLI output.
        let mut builder = reqwest::Client::builder().no_proxy();
        if let Some(timeout) = network.connect_timeout_seconds {
            if timeout == 0 {
                bail!("connect timeout must be greater than zero");
            }
            builder = builder.connect_timeout(std::time::Duration::from_secs(timeout));
        }
        if let Some(timeout) = network.timeout_seconds {
            if timeout == 0 {
                bail!("timeout must be greater than zero");
            }
            builder = builder.timeout(std::time::Duration::from_secs(timeout));
        }
        if let Some(user_agent) = network.user_agent {
            builder = builder.user_agent(user_agent);
        } else {
            builder = builder.user_agent("fetch/0.1");
        }
        let mut headers = reqwest::header::HeaderMap::new();
        for header in network.headers {
            let (name, value) = header
                .split_once(':')
                .context("request header must use the form 'Name: value'")?;
            let name = reqwest::header::HeaderName::from_bytes(name.trim().as_bytes())
                .context("invalid request header name")?;
            let value = reqwest::header::HeaderValue::from_str(value.trim())
                .context("invalid request header value")?;
            headers.insert(name, value);
        }
        match (network.http_user, network.http_password) {
            (Some(user), Some(password)) => {
                if headers.contains_key(reqwest::header::AUTHORIZATION) {
                    bail!(
                        "--http-user/--http-passwd cannot be combined with an Authorization header"
                    );
                }
                headers.insert(
                    reqwest::header::AUTHORIZATION,
                    basic_authorization_value(&user, &password)?,
                );
            }
            (Some(_), None) | (None, Some(_)) => {
                bail!("--http-user and --http-passwd must be provided together")
            }
            (None, None) => {}
        }
        let cookies = match network.cookie_file {
            Some(cookie_file) => load_cookies(&cookie_file)?,
            None => Vec::new(),
        };
        if network.netrc_path.is_some() && headers.contains_key(reqwest::header::AUTHORIZATION) {
            bail!(
                "--netrc-path cannot be combined with --http-user/--http-passwd or an Authorization header"
            );
        }
        let netrc = match network.netrc_path {
            Some(netrc_path) => load_netrc(&netrc_path)?,
            None => Vec::new(),
        };
        if !headers.is_empty() {
            builder = builder.default_headers(headers);
        }
        if network.all_proxy.is_some()
            || network.http_proxy.is_some()
            || network.https_proxy.is_some()
        {
            builder = builder.proxy(reqwest::Proxy::custom(move |url| {
                if bypasses_proxy(url, &network.no_proxy) {
                    return None;
                }
                match url.scheme() {
                    "http" => network
                        .http_proxy
                        .as_ref()
                        .or(network.all_proxy.as_ref())
                        .map(|proxy| proxy.as_str().to_owned()),
                    "https" => network
                        .https_proxy
                        .as_ref()
                        .or(network.all_proxy.as_ref())
                        .map(|proxy| proxy.as_str().to_owned()),
                    _ => None,
                }
            }));
        }
        Ok(Self {
            client: builder.build().context("building HTTP client")?,
            cookies: Arc::new(cookies),
            netrc: Arc::new(netrc),
        })
    }

    pub async fn download(&self, mut request: DownloadRequest) -> Result<DownloadResult> {
        if request.sources.is_empty() {
            bail!("at least one source is required");
        }
        validate_request(&request)?;
        let parent = request
            .output
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."));
        fs::create_dir_all(parent)
            .await
            .context("creating destination directory")?;
        request.output = resolve_output_path(
            &request.output,
            request.allow_overwrite || request.conditional_get,
            request.auto_file_renaming,
        )?;
        let staging = request.output.with_extension("fetch.part");
        let resume_path = request.output.with_extension("fetch.resume.json");
        prepare_output(
            &request.output,
            &staging,
            &resume_path,
            request.allow_overwrite || request.conditional_get,
        )
        .await?;
        let metadata = match self
            .probe(
                &request.sources[0],
                request.conditional_get.then_some(request.output.as_path()),
            )
            .await?
        {
            Some(metadata) => metadata,
            None => {
                let (bytes, sha256) = digest_file(&request.output).await?;
                if let Some(expected) = request.sha256.as_deref() {
                    if !sha256.eq_ignore_ascii_case(expected.trim()) {
                        bail!("SHA-256 mismatch for {}", request.output.display());
                    }
                }
                return Ok(DownloadResult {
                    path: request.output,
                    bytes,
                    sha256,
                });
            }
        };
        let sources = request
            .sources
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let resume = match metadata.length {
            Some(length) if staging.exists() => {
                load_resume(&resume_path, length, &sources, metadata.if_range.as_deref()).await?
            }
            Some(_) | None => None,
        };
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(resume.is_none())
            .open(&staging)
            .await?;
        if let Some(length) = metadata.length {
            configure_staging_file(&file, length, request.file_allocation).await?;
        }
        let file = Arc::new(Mutex::new(file));
        let rate_limit = request.max_download_limit.map(DownloadRateLimiter::new);

        if metadata.ranges && request.splits > 1 && metadata.length.is_some_and(|length| length > 0)
        {
            let length = metadata
                .length
                .expect("range-capable transfers have a known size");
            let state = Arc::new(Mutex::new(resume.unwrap_or(ResumeState {
                length,
                sources,
                validator: metadata.if_range.clone(),
                completed: Vec::new(),
            })));
            let parts = split_count(length, request.splits, request.min_split_size);
            let chunk = length.div_ceil(parts as u64);
            let connection_limits = request
                .sources
                .iter()
                .map(|source| {
                    (
                        server_key(source),
                        Arc::new(tokio::sync::Semaphore::new(
                            request.max_connections_per_server,
                        )),
                    )
                })
                .collect::<HashMap<_, _>>();
            let mut work = tokio::task::JoinSet::new();
            for index in 0..parts {
                let start = index as u64 * chunk;
                let end = (start + chunk).min(length) - 1;
                let range = ByteRange { start, end };
                if state.lock().await.completed.contains(&range) {
                    continue;
                }
                let source = request.sources[index % request.sources.len()].clone();
                let connection_limit = connection_limits
                    .get(&server_key(&source))
                    .expect("every request source has a connection limiter")
                    .clone();
                let client = self.client.clone();
                let cookies = self.cookies.clone();
                let netrc = self.netrc.clone();
                let file = file.clone();
                let state = state.clone();
                let resume_path = resume_path.clone();
                let rate_limit = rate_limit.clone();
                let if_range = metadata.if_range.clone();
                work.spawn(async move {
                    copy_range(
                        client,
                        source,
                        start,
                        end,
                        length,
                        if_range,
                        file,
                        connection_limit,
                        cookies,
                        netrc,
                        rate_limit,
                    )
                    .await?;
                    record_completed(state, resume_path, range).await
                });
            }
            while let Some(task) = work.join_next().await {
                task.context("download worker panicked")??;
            }
        } else {
            // A server that refuses byte ranges remains supported; no fake segmentation.
            copy_stream(
                self.client.clone(),
                request.sources[0].clone(),
                file.clone(),
                self.cookies.clone(),
                self.netrc.clone(),
                rate_limit,
            )
            .await?;
        }
        drop(file);
        let (bytes, digest) = digest_file(&staging).await?;
        if let Some(expected_bytes) = metadata.length {
            if bytes != expected_bytes {
                bail!("download size mismatch: expected {expected_bytes}, received {bytes}");
            }
        }
        if let Some(expected) = request.sha256.as_deref() {
            if !digest.eq_ignore_ascii_case(expected.trim()) {
                bail!("SHA-256 mismatch for {}", request.output.display());
            }
        }
        if (request.allow_overwrite || request.conditional_get) && request.output.exists() {
            fs::remove_file(&request.output)
                .await
                .context("removing existing destination before finalizing")?;
        }
        fs::rename(&staging, &request.output)
            .await
            .context("finalizing completed download")?;
        if resume_path.exists() {
            fs::remove_file(&resume_path).await?;
        }
        if request.remote_time {
            if let Some(modified) = metadata.last_modified {
                apply_remote_time(&request.output, modified)?;
            }
        }
        Ok(DownloadResult {
            path: request.output,
            bytes,
            sha256: digest,
        })
    }

    async fn probe(&self, source: &Url, existing: Option<&Path>) -> Result<Option<RemoteMetadata>> {
        if matches!(source.scheme(), "ftp" | "ftps" | "sftp") {
            return Ok(Some(RemoteMetadata {
                length: Some(transport::content_length(source.clone()).await?),
                // libcurl can perform FTP REST offsets; the transfer itself
                // checks the returned byte count before touching the output.
                ranges: true,
                if_range: None,
                last_modified: None,
            }));
        }
        let mut probe = self.client.head(source.clone());
        if let Some(existing) = existing {
            if let Ok(metadata) = fs::metadata(existing).await {
                if let Ok(modified) = metadata.modified() {
                    probe = probe.header(
                        reqwest::header::IF_MODIFIED_SINCE,
                        conditional_date(modified),
                    );
                }
            }
        }
        let response = request_with_session(probe, source, &self.cookies, &self.netrc)?
            .send()
            .await
            .context("probing source")?;
        if response.status() == reqwest::StatusCode::NOT_MODIFIED {
            return Ok(None);
        }
        if matches!(
            response.status(),
            reqwest::StatusCode::METHOD_NOT_ALLOWED | reqwest::StatusCode::NOT_IMPLEMENTED
        ) {
            return Ok(Some(RemoteMetadata {
                length: None,
                ranges: false,
                if_range: None,
                last_modified: None,
            }));
        }
        let response = response.error_for_status()?;
        let length = response.content_length();
        let ranges = response
            .headers()
            .get(reqwest::header::ACCEPT_RANGES)
            .is_some_and(|h| h.as_bytes().eq_ignore_ascii_case(b"bytes"));
        let if_range = select_if_range(response.headers());
        let last_modified = response
            .headers()
            .get(reqwest::header::LAST_MODIFIED)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| httpdate::parse_http_date(value).ok());
        Ok(Some(RemoteMetadata {
            length,
            ranges,
            if_range,
            last_modified,
        }))
    }
}

async fn prepare_output(
    output: &Path,
    staging: &Path,
    resume: &Path,
    allow_overwrite: bool,
) -> Result<()> {
    if output.exists() && !allow_overwrite {
        bail!(
            "destination already exists: {} (pass --allow-overwrite to replace it)",
            output.display()
        );
    }
    if allow_overwrite {
        if staging.exists() {
            fs::remove_file(staging)
                .await
                .context("removing stale partial download")?;
        }
        if resume.exists() {
            fs::remove_file(resume)
                .await
                .context("removing stale resume metadata")?;
        }
    }
    Ok(())
}

async fn configure_staging_file(
    file: &File,
    length: u64,
    allocation: FileAllocation,
) -> Result<()> {
    if matches!(allocation, FileAllocation::Prealloc) {
        file.set_len(length)
            .await
            .context("pre-sizing staging file")?;
    }
    Ok(())
}

fn resolve_output_path(
    requested: &Path,
    allow_overwrite: bool,
    auto_file_renaming: bool,
) -> Result<PathBuf> {
    if !requested.exists() || allow_overwrite {
        return Ok(requested.to_owned());
    }
    if !auto_file_renaming {
        bail!(
            "destination already exists: {} (pass --allow-overwrite or --auto-file-renaming)",
            requested.display()
        );
    }
    let parent = requested.parent().unwrap_or_else(|| Path::new("."));
    let stem = requested
        .file_stem()
        .and_then(|name| name.to_str())
        .context("destination filename is not valid UTF-8")?;
    let extension = requested.extension().and_then(|value| value.to_str());
    for suffix in 1..=9999 {
        let name = match extension {
            Some(extension) if !extension.is_empty() => format!("{stem}.{suffix}.{extension}"),
            _ => format!("{stem}.{suffix}"),
        };
        let candidate = parent.join(name);
        if !candidate.exists() {
            return Ok(candidate);
        }
    }
    bail!(
        "could not find a free filename after 9999 attempts for {}",
        requested.display()
    )
}

fn basic_authorization_value(user: &str, password: &str) -> Result<reqwest::header::HeaderValue> {
    let encoded = base64_encode(format!("{user}:{password}").as_bytes());
    reqwest::header::HeaderValue::from_str(&format!("Basic {encoded}"))
        .context("invalid HTTP Basic credentials")
}

fn base64_encode(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::with_capacity(input.len().div_ceil(3) * 4);
    for group in input.chunks(3) {
        let first = group[0];
        let second = *group.get(1).unwrap_or(&0);
        let third = *group.get(2).unwrap_or(&0);
        output.push(ALPHABET[(first >> 2) as usize] as char);
        output.push(ALPHABET[(((first & 0b11) << 4) | (second >> 4)) as usize] as char);
        output.push(if group.len() > 1 {
            ALPHABET[(((second & 0b1111) << 2) | (third >> 6)) as usize] as char
        } else {
            '='
        });
        output.push(if group.len() > 2 {
            ALPHABET[(third & 0b11_1111) as usize] as char
        } else {
            '='
        });
    }
    output
}

#[derive(Debug, Clone)]
struct StoredCookie {
    domain: String,
    path: String,
    secure: bool,
    name: String,
    value: String,
}

struct NetrcEntry {
    machine: String,
    login: String,
    password: String,
}

fn load_netrc(path: &Path) -> Result<Vec<NetrcEntry>> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("reading netrc file {}", path.display()))?;
    parse_netrc(&content)
}

fn parse_netrc(content: &str) -> Result<Vec<NetrcEntry>> {
    let tokens = content
        .lines()
        .flat_map(|line| {
            line.split('#')
                .next()
                .unwrap_or_default()
                .split_ascii_whitespace()
        })
        .collect::<Vec<_>>();
    let mut entries = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        let machine = match tokens[index] {
            "machine" => {
                index += 1;
                tokens
                    .get(index)
                    .context("netrc machine requires a host")?
                    .to_string()
            }
            "default" => "default".to_string(),
            other => bail!(
                "unsupported netrc token '{other}'; only machine/default, login, and password are supported"
            ),
        };
        index += 1;
        let mut login = None;
        let mut password = None;
        while index < tokens.len() && !matches!(tokens[index], "machine" | "default") {
            let key = tokens[index];
            index += 1;
            let value = tokens
                .get(index)
                .with_context(|| format!("netrc {key} requires a value"))?;
            index += 1;
            match key {
                "login" if login.is_none() => login = Some((*value).to_string()),
                "password" if password.is_none() => password = Some((*value).to_string()),
                "login" | "password" => bail!("duplicate netrc {key} for machine {machine}"),
                other => bail!("unsupported netrc token '{other}' for machine {machine}"),
            }
        }
        entries.push(NetrcEntry {
            machine,
            login: login.context("netrc machine entry requires login")?,
            password: password.context("netrc machine entry requires password")?,
        });
    }
    if entries.is_empty() {
        bail!("netrc file contains no machine entries");
    }
    Ok(entries)
}

fn load_cookies(path: &Path) -> Result<Vec<StoredCookie>> {
    let contents = std::fs::read_to_string(path)
        .with_context(|| format!("reading cookie file {}", path.display()))?;
    let mut cookies = Vec::new();
    for (index, line) in contents.lines().enumerate() {
        if let Some(cookie) = parse_netscape_cookie_line(line, index + 1)? {
            cookies.push(StoredCookie {
                domain: cookie.domain.to_owned(),
                path: cookie.path.to_owned(),
                secure: cookie.secure,
                name: cookie.name.to_owned(),
                value: cookie.value.to_owned(),
            });
        }
    }
    Ok(cookies)
}

fn request_with_session(
    request: reqwest::RequestBuilder,
    source: &Url,
    cookies: &[StoredCookie],
    netrc: &[NetrcEntry],
) -> Result<reqwest::RequestBuilder> {
    let request = if let Some(credentials) = netrc_credentials(source, netrc) {
        request.header(
            reqwest::header::AUTHORIZATION,
            basic_authorization_value(&credentials.login, &credentials.password)?,
        )
    } else {
        request
    };
    let values = cookies
        .iter()
        .filter(|cookie| cookie_matches(cookie, source))
        .map(|cookie| format!("{}={}", cookie.name, cookie.value))
        .collect::<Vec<_>>();
    if values.is_empty() {
        Ok(request)
    } else {
        Ok(request.header(reqwest::header::COOKIE, values.join("; ")))
    }
}

fn netrc_credentials<'a>(source: &Url, entries: &'a [NetrcEntry]) -> Option<&'a NetrcEntry> {
    let host = source.host_str()?;
    entries
        .iter()
        .find(|entry| entry.machine.eq_ignore_ascii_case(host))
        .or_else(|| entries.iter().find(|entry| entry.machine == "default"))
}

fn cookie_matches(cookie: &StoredCookie, source: &Url) -> bool {
    let Some(host) = source.host_str() else {
        return false;
    };
    let domain = cookie.domain.trim_start_matches('.');
    (host.eq_ignore_ascii_case(domain) || host.ends_with(&format!(".{domain}")))
        && source.path().starts_with(&cookie.path)
        && (!cookie.secure || source.scheme() == "https")
}

struct NetscapeCookie<'a> {
    domain: &'a str,
    path: &'a str,
    secure: bool,
    name: &'a str,
    value: &'a str,
}

fn parse_netscape_cookie_line(
    line: &str,
    line_number: usize,
) -> Result<Option<NetscapeCookie<'_>>> {
    let line = line.trim();
    if line.is_empty() || (line.starts_with('#') && !line.starts_with("#HttpOnly_")) {
        return Ok(None);
    }
    let line = line.strip_prefix("#HttpOnly_").unwrap_or(line);
    let fields = line.split('\t').collect::<Vec<_>>();
    if fields.len() != 7 {
        bail!("cookie line {line_number} must use Netscape's seven tab-separated fields");
    }
    let domain = fields[0].trim();
    let path = fields[2].trim();
    let secure = match fields[3].trim() {
        "TRUE" => true,
        "FALSE" => false,
        _ => bail!("cookie line {line_number} has an invalid secure flag"),
    };
    let name = fields[5].trim();
    if domain.trim_start_matches('.').is_empty()
        || domain.contains(['/', ':', ' '])
        || !path.starts_with('/')
        || name.is_empty()
    {
        bail!("cookie line {line_number} contains an invalid domain, path, or name");
    }
    Ok(Some(NetscapeCookie {
        domain,
        path,
        secure,
        name,
        value: fields[6],
    }))
}

fn bypasses_proxy(url: &Url, rules: &[String]) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    rules.iter().any(|rule| {
        let rule = rule.trim().trim_start_matches('.');
        rule == "*" || host.eq_ignore_ascii_case(rule) || host.ends_with(&format!(".{rule}"))
    })
}

async fn load_resume(
    path: &Path,
    length: u64,
    sources: &[String],
    validator: Option<&str>,
) -> Result<Option<ResumeState>> {
    let Ok(encoded) = fs::read(path).await else {
        return Ok(None);
    };
    let state: ResumeState = serde_json::from_slice(&encoded).context("parsing resume metadata")?;
    if state.length != length || state.sources != sources || state.validator.as_deref() != validator
    {
        return Ok(None);
    }
    Ok(Some(state))
}

async fn record_completed(
    state: Arc<Mutex<ResumeState>>,
    path: PathBuf,
    range: ByteRange,
) -> Result<()> {
    let encoded = {
        let mut state = state.lock().await;
        if !state.completed.contains(&range) {
            state.completed.push(range);
        }
        serde_json::to_vec_pretty(&*state)?
    };
    let temporary = path.with_extension("fetch.resume.tmp");
    fs::write(&temporary, encoded).await?;
    fs::rename(temporary, path).await?;
    Ok(())
}

struct RemoteMetadata {
    length: Option<u64>,
    ranges: bool,
    if_range: Option<String>,
    last_modified: Option<std::time::SystemTime>,
}

fn validate_request(request: &DownloadRequest) -> Result<()> {
    if request.max_connections_per_server == 0 {
        bail!("max connections per server must be greater than zero");
    }
    if request.min_split_size == 0 {
        bail!("min split size must be greater than zero");
    }
    if request.max_download_limit == Some(0) {
        bail!("max download limit must be greater than zero when specified");
    }
    if request.remote_time
        && request
            .sources
            .iter()
            .any(|source| !matches!(source.scheme(), "http" | "https"))
    {
        bail!("--remote-time currently supports HTTP(S) sources only");
    }
    for source in &request.sources {
        match source.scheme() {
            "http" | "https" => {}
            "ftp" | "ftps" | "sftp" if request.max_download_limit.is_none() => {}
            "ftp" | "ftps" | "sftp" => {
                bail!("--max-download-limit currently supports HTTP(S) transfers only");
            }
            other => bail!("unsupported transport: {other}"),
        }
        if source.host_str().is_none() {
            bail!("source has no host: {source}");
        }
    }
    Ok(())
}

fn conditional_date(modified: std::time::SystemTime) -> String {
    httpdate::fmt_http_date(modified)
}

fn select_if_range(headers: &reqwest::header::HeaderMap) -> Option<String> {
    if let Some(value) = headers
        .get(reqwest::header::ETAG)
        .and_then(|etag| etag.to_str().ok())
        && !value.trim_start().starts_with("W/")
    {
        return Some(value.to_owned());
    }
    headers
        .get(reqwest::header::LAST_MODIFIED)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn split_count(length: u64, requested: usize, min_split_size: u64) -> usize {
    let eligible_parts = (length / min_split_size).max(1).min(requested as u64) as usize;
    eligible_parts
        .min(length.min(usize::MAX as u64) as usize)
        .max(1)
}

fn server_key(source: &Url) -> String {
    format!(
        "{}://{}:{}",
        source.scheme(),
        source.host_str().unwrap_or_default(),
        source.port_or_known_default().unwrap_or_default()
    )
}

async fn copy_range(
    client: reqwest::Client,
    source: Url,
    start: u64,
    end: u64,
    total_length: u64,
    if_range: Option<String>,
    file: Arc<Mutex<File>>,
    connection_limit: Arc<tokio::sync::Semaphore>,
    cookies: Arc<Vec<StoredCookie>>,
    netrc: Arc<Vec<NetrcEntry>>,
    rate_limit: Option<Arc<DownloadRateLimiter>>,
) -> Result<()> {
    let _permit = connection_limit
        .acquire_owned()
        .await
        .context("connection limiter shut down")?;
    let is_ftp = matches!(source.scheme(), "ftp" | "ftps" | "sftp");
    if is_ftp {
        let body = transport::get_range(source, start, end).await?;
        let expected = end - start + 1;
        if body.len() as u64 != expected {
            bail!(
                "FTP(S)/SFTP range returned {} bytes; expected {expected}",
                body.len()
            );
        }
        if let Some(limit) = &rate_limit {
            limit.reserve(body.len() as u64).await;
        }
        let mut output = file.lock().await;
        output.seek(SeekFrom::Start(start)).await?;
        output.write_all(&body).await?;
        return Ok(());
    }
    let mut range_request =
        request_with_session(client.get(source.clone()), &source, &cookies, &netrc)?
            .header(reqwest::header::RANGE, format!("bytes={start}-{end}"));
    if let Some(validator) = if_range {
        range_request = range_request.header(reqwest::header::IF_RANGE, validator);
    }
    let response = range_request.send().await?.error_for_status()?;
    if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
        bail!("source ignored byte range request");
    }
    let content_range = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .context("range response omitted a valid Content-Range header")?;
    let (actual_start, actual_end, actual_total) = parse_content_range(content_range)?;
    if actual_start != start || actual_end != end {
        bail!("server returned byte range {actual_start}-{actual_end}; expected {start}-{end}");
    }
    if actual_total.is_some_and(|length| length != total_length) {
        bail!("server's Content-Range total does not match the probed source size");
    }
    let expected = end - start + 1;
    let mut stream = response.bytes_stream();
    let mut offset = start;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if offset - start + chunk.len() as u64 > expected {
            bail!("range returned more than {expected} bytes");
        }
        if let Some(limit) = &rate_limit {
            limit.reserve(chunk.len() as u64).await;
        }
        let mut output = file.lock().await;
        output.seek(SeekFrom::Start(offset)).await?;
        output.write_all(&chunk).await?;
        offset += chunk.len() as u64;
    }
    if offset - start != expected {
        bail!(
            "range returned {} bytes; expected {expected}",
            offset - start
        );
    }
    Ok(())
}

async fn copy_stream(
    client: reqwest::Client,
    source: Url,
    file: Arc<Mutex<File>>,
    cookies: Arc<Vec<StoredCookie>>,
    netrc: Arc<Vec<NetrcEntry>>,
    rate_limit: Option<Arc<DownloadRateLimiter>>,
) -> Result<()> {
    if matches!(source.scheme(), "ftp" | "ftps" | "sftp") {
        let body = transport::get(source).await?;
        if let Some(limit) = &rate_limit {
            limit.reserve(body.len() as u64).await;
        }
        let mut output = file.lock().await;
        output.seek(SeekFrom::Start(0)).await?;
        output.write_all(&body).await?;
        return Ok(());
    }
    let response = request_with_session(client.get(source.clone()), &source, &cookies, &netrc)?
        .send()
        .await?
        .error_for_status()?;
    let mut stream = response.bytes_stream();
    let mut output = file.lock().await;
    output.seek(SeekFrom::Start(0)).await?;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if let Some(limit) = &rate_limit {
            limit.reserve(chunk.len() as u64).await;
        }
        output.write_all(&chunk).await?;
    }
    Ok(())
}

struct DownloadRateLimiter {
    bytes_per_second: u64,
    next_available: Mutex<tokio::time::Instant>,
}

impl DownloadRateLimiter {
    fn new(bytes_per_second: u64) -> Arc<Self> {
        Arc::new(Self {
            bytes_per_second,
            next_available: Mutex::new(tokio::time::Instant::now()),
        })
    }

    async fn reserve(&self, bytes: u64) {
        let now = tokio::time::Instant::now();
        let wait_until = {
            let mut next = self.next_available.lock().await;
            let scheduled = (*next).max(now);
            *next = scheduled + reservation_duration(bytes, self.bytes_per_second);
            scheduled
        };
        tokio::time::sleep_until(wait_until).await;
    }
}

fn reservation_duration(bytes: u64, bytes_per_second: u64) -> std::time::Duration {
    let nanos = (u128::from(bytes) * 1_000_000_000)
        .div_ceil(u128::from(bytes_per_second))
        .min(u128::from(u64::MAX)) as u64;
    std::time::Duration::from_nanos(nanos)
}

fn parse_content_range(value: &str) -> Result<(u64, u64, Option<u64>)> {
    let (unit, value) = value
        .trim()
        .split_once(' ')
        .context("malformed Content-Range header")?;
    if !unit.eq_ignore_ascii_case("bytes") {
        bail!("unsupported Content-Range unit {unit}");
    }
    let (range, total) = value
        .split_once('/')
        .context("malformed Content-Range header")?;
    let (start, end) = range
        .split_once('-')
        .context("malformed Content-Range byte interval")?;
    let start = start
        .parse::<u64>()
        .context("invalid Content-Range start")?;
    let end = end.parse::<u64>().context("invalid Content-Range end")?;
    if end < start {
        bail!("Content-Range end precedes its start");
    }
    let total = if total == "*" {
        None
    } else {
        let total = total
            .parse::<u64>()
            .context("invalid Content-Range total")?;
        if total == 0 || end >= total {
            bail!("Content-Range interval exceeds its total length");
        }
        Some(total)
    };
    Ok((start, end, total))
}

async fn digest_file(path: &std::path::Path) -> Result<(u64, String)> {
    let mut input = File::open(path).await?;
    let mut buffer = [0_u8; 64 * 1024];
    let mut hasher = Sha256::new();
    let mut size = 0;
    loop {
        let read = input.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }
    Ok((size, hex::encode(hasher.finalize())))
}

fn apply_remote_time(path: &Path, modified: std::time::SystemTime) -> Result<()> {
    std::fs::File::options()
        .write(true)
        .open(path)
        .with_context(|| format!("opening {} to apply its remote timestamp", path.display()))?
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .with_context(|| format!("applying remote timestamp to {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_local_mtime_as_http_conditional_date() {
        let modified = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        let date = conditional_date(modified);
        assert_eq!(httpdate::parse_http_date(&date).unwrap(), modified);
    }

    #[test]
    fn calculates_rate_limit_reservation_duration() {
        assert_eq!(
            reservation_duration(1024, 1024),
            std::time::Duration::from_secs(1)
        );
        assert_eq!(
            reservation_duration(512, 1024),
            std::time::Duration::from_millis(500)
        );
    }

    #[test]
    fn parses_and_validates_content_range_intervals() {
        assert_eq!(
            parse_content_range("bytes 10-19/100").unwrap(),
            (10, 19, Some(100))
        );
        assert_eq!(parse_content_range("Bytes 0-5/*").unwrap(), (0, 5, None));
        assert!(parse_content_range("items 0-5/6").is_err());
        assert!(parse_content_range("bytes 5-4/6").is_err());
        assert!(parse_content_range("bytes 0-6/6").is_err());
    }

    #[test]
    fn prefers_strong_etags_for_if_range() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::ETAG, "W/\"weak\"".parse().unwrap());
        headers.insert(
            reqwest::header::LAST_MODIFIED,
            "Wed, 21 Oct 2015 07:28:00 GMT".parse().unwrap(),
        );
        assert_eq!(
            select_if_range(&headers).as_deref(),
            Some("Wed, 21 Oct 2015 07:28:00 GMT")
        );
        headers.insert(reqwest::header::ETAG, "\"strong\"".parse().unwrap());
        assert_eq!(select_if_range(&headers).as_deref(), Some("\"strong\""));
    }

    #[test]
    fn applies_server_timestamp_to_local_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("download.bin");
        std::fs::write(&path, b"payload").unwrap();
        let modified = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        apply_remote_time(&path, modified).unwrap();
        assert_eq!(
            std::fs::metadata(path).unwrap().modified().unwrap(),
            modified
        );
    }
    #[test]
    fn rejects_unknown_transports() {
        let source = Url::parse("ftp://example.test/file").unwrap();
        assert!(
            validate_request(&DownloadRequest {
                sources: vec![source],
                output: PathBuf::from("file"),
                splits: 1,
                min_split_size: DEFAULT_MIN_SPLIT_SIZE,
                max_connections_per_server: 1,
                max_download_limit: None,
                remote_time: false,
                allow_overwrite: false,
                conditional_get: false,
                auto_file_renaming: false,
                file_allocation: FileAllocation::Prealloc,
                sha256: None,
            })
            .is_ok()
        );
        let source = Url::parse("sftp://example.test/file").unwrap();
        assert!(
            validate_request(&DownloadRequest {
                sources: vec![source],
                output: PathBuf::from("file"),
                splits: 1,
                min_split_size: DEFAULT_MIN_SPLIT_SIZE,
                max_connections_per_server: 1,
                max_download_limit: None,
                remote_time: false,
                allow_overwrite: false,
                conditional_get: false,
                auto_file_renaming: false,
                file_allocation: FileAllocation::Prealloc,
                sha256: None,
            })
            .is_ok()
        );
        let source = Url::parse("file:///tmp/example").unwrap();
        assert!(
            validate_request(&DownloadRequest {
                sources: vec![source],
                output: PathBuf::from("file"),
                splits: 1,
                min_split_size: DEFAULT_MIN_SPLIT_SIZE,
                max_connections_per_server: 1,
                max_download_limit: None,
                remote_time: false,
                allow_overwrite: false,
                conditional_get: false,
                auto_file_renaming: false,
                file_allocation: FileAllocation::Prealloc,
                sha256: None,
            })
            .is_err()
        );
    }

    #[test]
    fn validates_connection_limit_and_authority_key() {
        let source = Url::parse("https://example.test:8443/file").unwrap();
        assert_eq!(server_key(&source), "https://example.test:8443");
        assert!(
            validate_request(&DownloadRequest {
                sources: vec![source],
                output: PathBuf::from("file"),
                splits: 1,
                min_split_size: DEFAULT_MIN_SPLIT_SIZE,
                max_connections_per_server: 0,
                max_download_limit: None,
                remote_time: false,
                allow_overwrite: false,
                conditional_get: false,
                auto_file_renaming: false,
                file_allocation: FileAllocation::Prealloc,
                sha256: None,
            })
            .is_err()
        );
    }

    #[test]
    fn restricts_download_rate_limits_to_http_family_transfers() {
        let mut request = DownloadRequest {
            sources: vec![Url::parse("ftp://example.test/file").unwrap()],
            output: PathBuf::from("file"),
            splits: 1,
            min_split_size: DEFAULT_MIN_SPLIT_SIZE,
            max_connections_per_server: 1,
            max_download_limit: Some(1024),
            remote_time: false,
            allow_overwrite: false,
            conditional_get: false,
            auto_file_renaming: false,
            file_allocation: FileAllocation::Prealloc,
            sha256: None,
        };
        assert!(validate_request(&request).is_err());
        request.remote_time = true;
        request.max_download_limit = None;
        assert!(validate_request(&request).is_err());
        request.sources = vec![Url::parse("https://example.test/file").unwrap()];
        assert!(validate_request(&request).is_ok());
        request.max_download_limit = Some(0);
        assert!(validate_request(&request).is_err());
    }

    #[test]
    fn limits_splits_using_aria2_minimum_range_rule() {
        const MIB: u64 = 1024 * 1024;
        assert_eq!(split_count(20 * MIB, 4, 10 * MIB), 2);
        assert_eq!(split_count(20 * MIB, 4, 15 * MIB), 1);
        assert_eq!(split_count(100 * MIB, 3, 20 * MIB), 3);
    }

    #[test]
    fn parses_netscape_cookie_records_without_loading_ambient_state() {
        let cookie = parse_netscape_cookie_line(
            ".example.test\tTRUE\t/private\tTRUE\t2147483647\tsession\tabc123",
            1,
        )
        .unwrap()
        .unwrap();
        assert_eq!(cookie.domain, ".example.test");
        assert_eq!(cookie.path, "/private");
        assert!(cookie.secure);
        assert_eq!(cookie.name, "session");
        assert_eq!(cookie.value, "abc123");
        assert!(
            parse_netscape_cookie_line("# comment", 2)
                .unwrap()
                .is_none()
        );
        assert!(parse_netscape_cookie_line("example.test\tTRUE\t/\tBAD\t0\tx\ty", 3).is_err());
        assert!(parse_netscape_cookie_line("example.test\tTRUE\t/\tFALSE\t0\tx", 4).is_err());
    }

    #[test]
    fn scopes_loaded_cookies_by_domain_path_and_tls() {
        let cookie = StoredCookie {
            domain: ".example.test".into(),
            path: "/private".into(),
            secure: true,
            name: "session".into(),
            value: "abc".into(),
        };
        assert!(cookie_matches(
            &cookie,
            &Url::parse("https://api.example.test/private/file").unwrap()
        ));
        assert!(!cookie_matches(
            &cookie,
            &Url::parse("http://api.example.test/private/file").unwrap()
        ));
        assert!(!cookie_matches(
            &cookie,
            &Url::parse("https://api.example.test/public/file").unwrap()
        ));
        assert!(!cookie_matches(
            &cookie,
            &Url::parse("https://example.invalid/private/file").unwrap()
        ));
    }

    #[test]
    fn encodes_basic_auth_without_a_new_dependency() {
        assert_eq!(
            base64_encode(b"Aladdin:open sesame"),
            "QWxhZGRpbjpvcGVuIHNlc2FtZQ=="
        );
        assert_eq!(
            basic_authorization_value("Aladdin", "open sesame")
                .unwrap()
                .to_str()
                .unwrap(),
            "Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ=="
        );
        assert!(
            Downloader::with_network(NetworkOptions {
                http_user: Some("user".into()),
                ..Default::default()
            })
            .is_err()
        );
    }

    #[test]
    fn parses_and_scopes_explicit_netrc_entries() {
        let entries = parse_netrc(
            "machine api.example.test login build password secret\ndefault login fallback password fallback-secret\n",
        )
        .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(
            netrc_credentials(
                &Url::parse("https://api.example.test/file").unwrap(),
                &entries
            )
            .unwrap()
            .login,
            "build"
        );
        assert_eq!(
            netrc_credentials(
                &Url::parse("https://other.example.test/file").unwrap(),
                &entries
            )
            .unwrap()
            .login,
            "fallback"
        );
        assert!(parse_netrc("machine host login user account unsupported password pass").is_err());
        assert!(parse_netrc("machine host login user").is_err());
    }

    #[tokio::test]
    async fn persists_and_loads_compatible_resume_state() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("file.fetch.resume.json");
        let state = Arc::new(Mutex::new(ResumeState {
            length: 16,
            sources: vec!["https://example.test/file".into()],
            validator: Some("\"v1\"".into()),
            completed: Vec::new(),
        }));
        record_completed(state, path.clone(), ByteRange { start: 0, end: 7 })
            .await
            .unwrap();
        assert!(
            load_resume(&path, 16, &["https://example.test/file".into()], None)
                .await
                .unwrap()
                .is_none()
        );
        let restored = load_resume(
            &path,
            16,
            &["https://example.test/file".into()],
            Some("\"v1\""),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(restored.completed, vec![ByteRange { start: 0, end: 7 }]);
    }

    #[tokio::test]
    async fn overwrite_policy_protects_completed_targets_and_clears_stale_state() {
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("file.bin");
        let staging = output.with_extension("fetch.part");
        let resume = output.with_extension("fetch.resume.json");
        fs::write(&output, b"completed").await.unwrap();
        fs::write(&staging, b"partial").await.unwrap();
        fs::write(&resume, b"resume").await.unwrap();
        assert!(
            prepare_output(&output, &staging, &resume, false)
                .await
                .is_err()
        );
        prepare_output(&output, &staging, &resume, true)
            .await
            .unwrap();
        assert!(output.exists());
        assert!(!staging.exists());
        assert!(!resume.exists());
    }

    #[test]
    fn auto_file_renaming_preserves_extension_and_existing_files() {
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("archive.iso");
        std::fs::write(&output, b"existing").unwrap();
        std::fs::write(directory.path().join("archive.1.iso"), b"existing").unwrap();
        assert_eq!(
            resolve_output_path(&output, false, true).unwrap(),
            directory.path().join("archive.2.iso")
        );
        assert!(resolve_output_path(&output, false, false).is_err());
        assert_eq!(resolve_output_path(&output, true, true).unwrap(), output);
    }

    #[tokio::test]
    async fn allocation_mode_controls_staging_file_size() {
        let directory = tempfile::tempdir().unwrap();
        let none = File::create(directory.path().join("none.part"))
            .await
            .unwrap();
        configure_staging_file(&none, 32, FileAllocation::None)
            .await
            .unwrap();
        assert_eq!(none.metadata().await.unwrap().len(), 0);
        let prealloc = File::create(directory.path().join("prealloc.part"))
            .await
            .unwrap();
        configure_staging_file(&prealloc, 32, FileAllocation::Prealloc)
            .await
            .unwrap();
        assert_eq!(prealloc.metadata().await.unwrap().len(), 32);
    }

    #[test]
    fn matches_no_proxy_hosts_without_overmatching() {
        let url = Url::parse("https://packages.example.test/archive").unwrap();
        assert!(bypasses_proxy(&url, &["example.test".into()]));
        assert!(!bypasses_proxy(&url, &["ample.test".into()]));
        assert!(bypasses_proxy(&url, &["*".into()]));
    }

    #[test]
    fn rejects_a_zero_request_timeout() {
        assert!(
            Downloader::with_network(NetworkOptions {
                timeout_seconds: Some(0),
                ..Default::default()
            })
            .is_err()
        );
    }

    #[test]
    fn rejects_a_zero_connect_timeout() {
        assert!(
            Downloader::with_network(NetworkOptions {
                connect_timeout_seconds: Some(0),
                ..Default::default()
            })
            .is_err()
        );
    }

    #[tokio::test]
    #[ignore = "requires loopback networking, which the desktop sandbox forbids"]
    async fn downloads_segmented_bytes_from_a_real_http_server() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 1024];
                let length = socket.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..length]);
                let body = b"abcdef";
                if request.starts_with("HEAD ") {
                    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nAccept-Ranges: bytes\r\nETag: \"version-1\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nConnection: close\r\n\r\n").await.unwrap();
                    continue;
                }
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains("if-range: \"version-1\"")
                );
                let range = request
                    .lines()
                    .find_map(|line| {
                        line.strip_prefix("range: bytes=")
                            .or_else(|| line.strip_prefix("Range: bytes="))
                    })
                    .unwrap();
                let (start, end) = range.split_once('-').unwrap();
                let start: usize = start.parse().unwrap();
                let end: usize = end.parse().unwrap();
                let response = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/6\r\nConnection: close\r\n\r\n",
                    end - start + 1,
                    start,
                    end
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                socket.write_all(&body[start..=end]).await.unwrap();
            }
        });
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("download.bin");
        let result = Downloader::new()
            .download(DownloadRequest {
                sources: vec![Url::parse(&format!("http://{address}/file")).unwrap()],
                output: output.clone(),
                splits: 2,
                min_split_size: 1,
                max_connections_per_server: 2,
                max_download_limit: None,
                remote_time: true,
                allow_overwrite: false,
                conditional_get: false,
                auto_file_renaming: false,
                file_allocation: FileAllocation::Prealloc,
                sha256: None,
            })
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(result.bytes, 6);
        assert_eq!(fs::read(&output).await.unwrap(), b"abcdef");
        assert_eq!(
            std::fs::metadata(output).unwrap().modified().unwrap(),
            httpdate::parse_http_date("Wed, 21 Oct 2015 07:28:00 GMT").unwrap()
        );
    }

    #[tokio::test]
    #[ignore = "requires loopback networking, which the desktop sandbox forbids"]
    async fn conditional_get_keeps_existing_file_when_server_returns_304() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            loop {
                let length = socket.read(&mut buffer).await.unwrap();
                request.extend_from_slice(&buffer[..length]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8_lossy(&request).to_ascii_lowercase();
            assert!(request.contains("if-modified-since:"));
            socket
                .write_all(b"HTTP/1.1 304 Not Modified\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        });

        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("existing.bin");
        fs::write(&output, b"keep this local copy").await.unwrap();
        let result = Downloader::new()
            .download(DownloadRequest {
                sources: vec![Url::parse(&format!("http://{address}/file")).unwrap()],
                output: output.clone(),
                splits: 1,
                min_split_size: DEFAULT_MIN_SPLIT_SIZE,
                max_connections_per_server: 1,
                max_download_limit: None,
                remote_time: false,
                allow_overwrite: false,
                conditional_get: true,
                auto_file_renaming: false,
                file_allocation: FileAllocation::Prealloc,
                sha256: None,
            })
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(result.bytes, 20);
        assert_eq!(fs::read(output).await.unwrap(), b"keep this local copy");
    }

    #[tokio::test]
    #[ignore = "requires loopback networking, which the desktop sandbox forbids"]
    async fn streams_chunked_http_when_head_has_no_content_length() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                loop {
                    let length = socket.read(&mut buffer).await.unwrap();
                    request.extend_from_slice(&buffer[..length]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                if request.starts_with(b"HEAD ") {
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
                        .await
                        .unwrap();
                } else {
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n",
                        )
                        .await
                        .unwrap();
                }
            }
        });

        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("chunked.bin");
        let result = Downloader::new()
            .download(DownloadRequest {
                sources: vec![Url::parse(&format!("http://{address}/file")).unwrap()],
                output: output.clone(),
                splits: 4,
                min_split_size: DEFAULT_MIN_SPLIT_SIZE,
                max_connections_per_server: 4,
                max_download_limit: None,
                remote_time: false,
                allow_overwrite: false,
                conditional_get: false,
                auto_file_renaming: false,
                file_allocation: FileAllocation::Prealloc,
                sha256: None,
            })
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(result.bytes, 6);
        assert_eq!(fs::read(output).await.unwrap(), b"abcdef");
    }

    #[tokio::test]
    #[ignore = "requires loopback networking, which the desktop sandbox forbids"]
    async fn routes_http_transfers_through_an_explicit_proxy() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 1024];
                let length = socket.read(&mut request).await.unwrap();
                let request = String::from_utf8_lossy(&request[..length]);
                if request.starts_with("HEAD ") {
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                } else {
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\nvia",
                        )
                        .await
                        .unwrap();
                }
            }
        });
        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("proxied.bin");
        let downloader = Downloader::with_network(NetworkOptions {
            all_proxy: Some(proxy),
            ..Default::default()
        })
        .unwrap();
        downloader
            .download(DownloadRequest {
                sources: vec![Url::parse("http://origin.invalid/file").unwrap()],
                output: output.clone(),
                splits: 1,
                min_split_size: DEFAULT_MIN_SPLIT_SIZE,
                max_connections_per_server: 1,
                max_download_limit: None,
                remote_time: false,
                allow_overwrite: false,
                conditional_get: false,
                auto_file_renaming: false,
                file_allocation: FileAllocation::Prealloc,
                sha256: None,
            })
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(fs::read(output).await.unwrap(), b"via");
    }
}
