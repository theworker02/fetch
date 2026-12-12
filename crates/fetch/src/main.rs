use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use fetch::{
    config::FetchConfig,
    daemon,
    download::{DownloadRequest, Downloader, FileAllocation, NetworkOptions},
    input_file, metalink, torrent,
};
use url::Url;

#[derive(Debug, Parser)]
#[command(name = "fetch", version, about = "Rust-native multi-source downloader")]
struct Cli {
    /// Fetch configuration file. Unsupported aria2 options fail explicitly.
    #[arg(long, global = true)]
    conf_path: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum FileAllocationArg {
    None,
    Prealloc,
}

impl From<FileAllocationArg> for FileAllocation {
    fn from(value: FileAllocationArg) -> Self {
        match value {
            FileAllocationArg::None => Self::None,
            FileAllocationArg::Prealloc => Self::Prealloc,
        }
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Download one or more HTTP(S), FTP(S), or SFTP sources into a local file.
    Get {
        /// Source URIs supplied directly on the command line.
        sources: Vec<Url>,
        /// Read additional source URIs from an aria2-style input file. Repeatable.
        #[arg(long = "input-file", short = 'i')]
        input_files: Vec<PathBuf>,
        /// Output for direct sources, or fallback for one input-file job without `out=`.
        #[arg(short, long)]
        output: Option<PathBuf>,
        #[arg(short = 's', long, default_value_t = 4, value_parser = parse_splits)]
        splits: usize,
        /// Minimum range size before parallel splitting (aria2: -k). Supports K, M, and G.
        #[arg(short = 'k', long = "min-split-size", default_value = "20M", value_parser = parse_size)]
        min_split_size: u64,
        /// Maximum concurrent requests to one server (aria2: -x).
        #[arg(short = 'x', long = "max-connection-per-server", default_value_t = 1, value_parser = parse_splits)]
        max_connections_per_server: usize,
        /// HTTP(S) bandwidth cap per download in bytes/sec; 0 means unlimited (K/M/G suffixes).
        #[arg(long = "max-download-limit", default_value = "0", value_parser = parse_rate)]
        max_download_limit: u64,
        /// Maximum transfer attempts (aria2: --max-tries); overrides fetch.conf.
        #[arg(long = "max-tries", value_parser = parse_positive_usize)]
        max_tries: Option<usize>,
        /// Seconds to wait between failed transfer attempts; overrides fetch.conf.
        #[arg(long = "retry-wait")]
        retry_wait: Option<u64>,
        /// Replace an existing completed destination and restart from scratch.
        #[arg(long = "allow-overwrite")]
        allow_overwrite: bool,
        /// Reuse an existing file when the HTTP server reports it is unchanged.
        #[arg(long = "conditional-get")]
        conditional_get: bool,
        /// Apply the server's Last-Modified timestamp to the completed file.
        #[arg(short = 'R', long = "remote-time")]
        remote_time: bool,
        /// Select a numbered sibling filename when the destination already exists.
        #[arg(long = "auto-file-renaming")]
        auto_file_renaming: bool,
        /// Staging-file allocation policy; `prealloc` pre-sizes the file and `none` does not.
        #[arg(long = "file-allocation", value_enum, default_value = "prealloc")]
        file_allocation: FileAllocationArg,
        /// Expected SHA-256 digest, in lowercase or uppercase hex.
        #[arg(long)]
        sha256: Option<String>,
        /// Proxy URL for every HTTP(S) request (compatible with aria2's --all-proxy).
        #[arg(long, env = "ALL_PROXY")]
        all_proxy: Option<Url>,
        /// Proxy URL for HTTP requests (compatible with --http-proxy).
        #[arg(long, env = "HTTP_PROXY")]
        http_proxy: Option<Url>,
        /// Proxy URL for HTTPS requests (compatible with --https-proxy).
        #[arg(long, env = "HTTPS_PROXY")]
        https_proxy: Option<Url>,
        /// Comma-separated hosts that must bypass configured HTTP(S) proxies.
        #[arg(long, value_delimiter = ',', env = "NO_PROXY")]
        no_proxy: Vec<String>,
        /// HTTP user-agent value (compatible with --user-agent).
        #[arg(long)]
        user_agent: Option<String>,
        /// HTTP Basic username. Requires --http-passwd.
        #[arg(long = "http-user")]
        http_user: Option<String>,
        /// HTTP Basic password. Prefer FETCH_HTTP_PASSWD over a visible command argument.
        #[arg(
            long = "http-passwd",
            env = "FETCH_HTTP_PASSWD",
            hide_env_values = true
        )]
        http_password: Option<String>,
        /// Additional HTTP request header in 'Name: value' form; repeatable.
        #[arg(long = "header")]
        headers: Vec<String>,
        /// Load HTTP(S) cookies from a Netscape-format cookie file.
        #[arg(long = "load-cookies")]
        cookie_file: Option<PathBuf>,
        /// Load explicit per-host HTTP Basic credentials from a strict `.netrc` file.
        #[arg(long = "netrc-path")]
        netrc_path: Option<PathBuf>,
        /// Total HTTP(S) request deadline in seconds. This differs from aria2's socket timeout.
        #[arg(long)]
        timeout: Option<u64>,
        /// HTTP(S) connection-establishment timeout in seconds.
        #[arg(long = "connect-timeout")]
        connect_timeout: Option<u64>,
    },
    /// Resolve a Metalink document and download its selected file.
    Metalink {
        manifest: PathBuf,
        #[arg(short, long)]
        output: PathBuf,
        #[arg(short = 's', long, default_value_t = 4)]
        splits: usize,
        /// Minimum range size before parallel splitting (aria2: -k). Supports K, M, and G.
        #[arg(short = 'k', long = "min-split-size", default_value = "20M", value_parser = parse_size)]
        min_split_size: u64,
        /// Maximum concurrent requests to one server (aria2: -x).
        #[arg(short = 'x', long = "max-connection-per-server", default_value_t = 1, value_parser = parse_splits)]
        max_connections_per_server: usize,
        /// HTTP(S) bandwidth cap per Metalink download in bytes/sec; 0 means unlimited.
        #[arg(long = "max-download-limit", default_value = "0", value_parser = parse_rate)]
        max_download_limit: u64,
        /// Maximum transfer attempts (aria2: --max-tries); overrides fetch.conf.
        #[arg(long = "max-tries", value_parser = parse_positive_usize)]
        max_tries: Option<usize>,
        /// Seconds to wait between failed transfer attempts; overrides fetch.conf.
        #[arg(long = "retry-wait")]
        retry_wait: Option<u64>,
        /// Apply the server's Last-Modified timestamp to the completed Metalink file.
        #[arg(short = 'R', long = "remote-time")]
        remote_time: bool,
        /// Replace an existing completed destination and restart from scratch.
        #[arg(long = "allow-overwrite")]
        allow_overwrite: bool,
        /// Select a numbered sibling filename when the destination already exists.
        #[arg(long = "auto-file-renaming")]
        auto_file_renaming: bool,
        /// Staging-file allocation policy; `prealloc` pre-sizes the file and `none` does not.
        #[arg(long = "file-allocation", value_enum, default_value = "prealloc")]
        file_allocation: FileAllocationArg,
        /// HTTP Basic username. Requires --http-passwd.
        #[arg(long = "http-user")]
        http_user: Option<String>,
        /// HTTP Basic password. Prefer FETCH_HTTP_PASSWD over a visible command argument.
        #[arg(
            long = "http-passwd",
            env = "FETCH_HTTP_PASSWD",
            hide_env_values = true
        )]
        http_password: Option<String>,
        /// Load HTTP(S) cookies from a Netscape-format cookie file.
        #[arg(long = "load-cookies")]
        cookie_file: Option<PathBuf>,
        /// Load explicit per-host HTTP Basic credentials from a strict `.netrc` file.
        #[arg(long = "netrc-path")]
        netrc_path: Option<PathBuf>,
    },
    /// Run the local JSON-RPC daemon. It binds only to the selected local address.
    Daemon {
        #[arg(long, default_value = "127.0.0.1:6800")]
        listen: std::net::SocketAddr,
        /// Require this RPC token. Prefer the FETCH_RPC_SECRET environment variable.
        #[arg(long, env = "FETCH_RPC_SECRET", hide_env_values = true)]
        rpc_secret: Option<String>,
    },
    /// Download a magnet link or .torrent URL through the BitTorrent engine.
    Torrent {
        input: String,
        #[arg(short, long)]
        output_directory: PathBuf,
    },
}

fn parse_splits(input: &str) -> Result<usize, String> {
    let value = input
        .parse::<usize>()
        .map_err(|_| "splits must be a positive integer".to_owned())?;
    if (1..=64).contains(&value) {
        Ok(value)
    } else {
        Err("splits must be between 1 and 64".to_owned())
    }
}

fn parse_size(input: &str) -> Result<u64, String> {
    let value = input.trim();
    let (number, multiplier) = match value.as_bytes().last().copied() {
        Some(b'K' | b'k') => (&value[..value.len() - 1], 1024_u64),
        Some(b'M' | b'm') => (&value[..value.len() - 1], 1024_u64 * 1024),
        Some(b'G' | b'g') => (&value[..value.len() - 1], 1024_u64 * 1024 * 1024),
        _ => (value, 1),
    };
    let parsed = number.parse::<u64>().map_err(|_| {
        "size must be a positive integer with an optional K, M, or G suffix".to_owned()
    })?;
    parsed
        .checked_mul(multiplier)
        .filter(|size| *size > 0)
        .ok_or_else(|| "size must be greater than zero and within u64 range".to_owned())
}

fn parse_rate(input: &str) -> Result<u64, String> {
    if input.trim() == "0" {
        Ok(0)
    } else {
        parse_size(input)
    }
}

fn parse_positive_usize(input: &str) -> Result<usize, String> {
    let value = input
        .parse::<usize>()
        .map_err(|_| "value must be a positive integer".to_owned())?;
    if value == 0 {
        Err("value must be greater than zero".to_owned())
    } else {
        Ok(value)
    }
}

async fn download_with_retry(
    downloader: &Downloader,
    request: DownloadRequest,
    max_tries: usize,
    retry_wait_seconds: u64,
) -> Result<fetch::download::DownloadResult> {
    if max_tries == 0 {
        anyhow::bail!("max tries must be greater than zero");
    }
    let mut last_error = None;
    for attempt in 1..=max_tries {
        match downloader.clone().download(request.clone()).await {
            Ok(result) => return Ok(result),
            Err(error) => last_error = Some(error),
        }
        if attempt < max_tries {
            if retry_wait_seconds > 0 {
                tokio::time::sleep(std::time::Duration::from_secs(retry_wait_seconds)).await;
            }
            eprintln!("download attempt {attempt}/{max_tries} failed; retrying");
        }
    }
    Err(last_error.expect("max_tries is validated positive"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_binary_size_suffixes() {
        assert_eq!(parse_size("1K"), Ok(1024));
        assert_eq!(parse_size("20M"), Ok(20 * 1024 * 1024));
        assert_eq!(parse_size("2g"), Ok(2 * 1024 * 1024 * 1024));
        assert!(parse_size("0").is_err());
        assert!(parse_size("1T").is_err());
        assert_eq!(parse_rate("0"), Ok(0));
        assert_eq!(parse_rate("256K"), Ok(256 * 1024));
        assert_eq!(parse_positive_usize("5"), Ok(5));
        assert!(parse_positive_usize("0").is_err());
    }

    #[tokio::test]
    #[ignore = "requires loopback networking, which the desktop sandbox forbids"]
    async fn retries_a_transient_http_failure() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for attempt in 0..3 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 1024];
                let _length = socket.read(&mut request).await.unwrap();
                if attempt == 0 {
                    socket
                        .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await
                        .unwrap();
                } else if request.starts_with(b"HEAD ") {
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                } else {
                    socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\nok!",
                        )
                        .await
                        .unwrap();
                }
            }
        });

        let directory = tempfile::tempdir().unwrap();
        let output = directory.path().join("retried.bin");
        let result = download_with_retry(
            &Downloader::new(),
            DownloadRequest {
                sources: vec![Url::parse(&format!("http://{address}/file")).unwrap()],
                output: output.clone(),
                splits: 1,
                min_split_size: fetch::download::DEFAULT_MIN_SPLIT_SIZE,
                max_connections_per_server: 1,
                max_download_limit: None,
                remote_time: false,
                allow_overwrite: false,
                conditional_get: false,
                auto_file_renaming: false,
                file_allocation: FileAllocation::None,
                sha256: None,
            },
            2,
            0,
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(result.bytes, 3);
        assert_eq!(tokio::fs::read(output).await.unwrap(), b"ok!");
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = match cli.conf_path {
        Some(path) => FetchConfig::from_file(&path)?,
        None => FetchConfig::default(),
    };
    match cli.command {
        Command::Get {
            sources,
            input_files,
            output,
            splits,
            min_split_size,
            max_connections_per_server,
            max_download_limit,
            max_tries,
            retry_wait,
            allow_overwrite,
            conditional_get,
            remote_time,
            auto_file_renaming,
            file_allocation,
            sha256,
            all_proxy,
            http_proxy,
            https_proxy,
            no_proxy,
            user_agent,
            http_user,
            http_password,
            headers,
            cookie_file,
            netrc_path,
            timeout,
            connect_timeout,
        } => {
            let mut jobs = input_files
                .into_iter()
                .try_fold(Vec::new(), |mut all, path| {
                    all.extend(input_file::read(&path)?);
                    Ok::<_, anyhow::Error>(all)
                })?;
            if !sources.is_empty() {
                jobs.insert(
                    0,
                    input_file::InputJob {
                        sources,
                        output: output.clone(),
                    },
                );
            }
            if jobs.is_empty() {
                anyhow::bail!("provide at least one source URI or --input-file");
            }
            if sha256.is_some() && jobs.len() > 1 {
                anyhow::bail!("--sha256 applies to one download; use a single source job");
            }
            if jobs.len() == 1 && jobs[0].output.is_none() {
                jobs[0].output = output;
            }
            if jobs.iter().any(|job| job.output.is_none()) {
                anyhow::bail!(
                    "each input-file job needs an indented out=FILE option when downloading multiple jobs"
                );
            }
            let network = NetworkOptions {
                all_proxy: all_proxy.or(config.all_proxy.clone()),
                http_proxy: http_proxy.or(config.http_proxy.clone()),
                https_proxy: https_proxy.or(config.https_proxy.clone()),
                no_proxy: config.no_proxy.iter().cloned().chain(no_proxy).collect(),
                user_agent: user_agent.or_else(|| config.user_agent.clone()),
                http_user,
                http_password,
                headers: config.headers.iter().cloned().chain(headers).collect(),
                cookie_file,
                netrc_path,
                connect_timeout_seconds: connect_timeout.or(config.connect_timeout_seconds),
                timeout_seconds: timeout.or(config.timeout_seconds),
            };
            let downloader = Downloader::with_network(network)?;
            let max_tries = max_tries.unwrap_or(config.max_tries);
            let retry_wait = retry_wait.unwrap_or(config.retry_wait_seconds);
            for job in jobs {
                let output = job.output.expect("validated above");
                let result = Box::pin(download_with_retry(
                    &downloader,
                    DownloadRequest {
                        sources: job.sources,
                        output,
                        splits,
                        min_split_size,
                        max_connections_per_server,
                        max_download_limit: (max_download_limit > 0).then_some(max_download_limit),
                        remote_time,
                        allow_overwrite,
                        conditional_get,
                        auto_file_renaming,
                        file_allocation: file_allocation.into(),
                        sha256: sha256.clone(),
                    },
                    max_tries,
                    retry_wait,
                ))
                .await?;
                println!(
                    "completed {} ({} bytes, sha256={})",
                    result.path.display(),
                    result.bytes,
                    result.sha256
                );
            }
        }
        Command::Metalink {
            manifest,
            output,
            splits,
            min_split_size,
            max_connections_per_server,
            max_download_limit,
            max_tries,
            retry_wait,
            allow_overwrite,
            remote_time,
            auto_file_renaming,
            file_allocation,
            http_user,
            http_password,
            cookie_file,
            netrc_path,
        } => {
            let entry = metalink::read(&manifest).await?;
            let downloader = Downloader::with_network(NetworkOptions {
                all_proxy: config.all_proxy.clone(),
                http_proxy: config.http_proxy.clone(),
                https_proxy: config.https_proxy.clone(),
                no_proxy: config.no_proxy.clone(),
                user_agent: config.user_agent.clone(),
                http_user,
                http_password,
                headers: config.headers.clone(),
                cookie_file,
                netrc_path,
                connect_timeout_seconds: config.connect_timeout_seconds,
                timeout_seconds: config.timeout_seconds,
                ..Default::default()
            })?;
            let result = Box::pin(download_with_retry(
                &downloader,
                DownloadRequest {
                    sources: entry.sources.clone(),
                    output,
                    splits,
                    min_split_size,
                    max_connections_per_server,
                    max_download_limit: (max_download_limit > 0).then_some(max_download_limit),
                    remote_time,
                    allow_overwrite,
                    conditional_get: false,
                    auto_file_renaming,
                    file_allocation: file_allocation.into(),
                    sha256: entry.sha256.clone(),
                },
                max_tries.unwrap_or(config.max_tries),
                retry_wait.unwrap_or(config.retry_wait_seconds),
            ))
            .await?;
            metalink::verify_pieces(&result.path, &entry).await?;
            println!(
                "completed {} ({} bytes, sha256={})",
                result.path.display(),
                result.bytes,
                result.sha256
            );
        }
        Command::Daemon { listen, rpc_secret } => {
            daemon::serve_with_config(listen, config, rpc_secret).await?
        }
        Command::Torrent {
            input,
            output_directory,
        } => torrent::download(input, output_directory).await?,
    }
    Ok(())
}
