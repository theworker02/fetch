# Fetch compatibility matrix

This is the authoritative migration status for user-facing aria2-style
configuration. `Supported` means Fetch parses, validates, and wires the value
to its active implementation. `Planned` means it is intentionally rejected or
absent rather than silently ignored.

| aria2-style option / surface | Status | Fetch equivalent or note |
| --- | --- | --- |
| `max-concurrent-downloads` | Supported | `fetch.conf`; bounds daemon jobs |
| `max-tries`, `retry-wait` | Supported | CLI `get` and `metalink` flags override `fetch.conf`; retries reuse resumable staging; daemon retains its own HTTP-family retry policy |
| `continue` | Supported | controls restart requeueing of safely restorable jobs |
| `all-proxy`, `http-proxy`, `https-proxy`, `no-proxy` | Supported | CLI and `fetch.conf` HTTP(S) controls; no ambient proxy inheritance |
| `header`, `user-agent` | Supported | CLI and `fetch.conf` HTTP(S) controls; repeated config `header` values are supported |
| `timeout` | Supported with Fetch semantics | CLI or `fetch.conf` HTTP(S) total request deadline in seconds; aria2 uses a socket timeout |
| `connect-timeout` | Fetch extension | CLI or `fetch.conf` HTTP(S) TCP/TLS connection-establishment deadline in seconds |
| `max-connection-per-server` (`-x`) | Supported | CLI HTTP(S)/FTP(S)/SFTP and Metalink per-authority concurrent range-request cap |
| `min-split-size` (`-k`) | Supported | CLI HTTP(S)/FTP(S)/SFTP and Metalink range splitter; K/M/G suffixes and aria2's 2× threshold |
| `allow-overwrite` | Supported | CLI replacement of an existing completed target; stale partial/resume state is discarded explicitly |
| `auto-file-renaming` | Supported | CLI chooses `name.N.ext` sibling paths (1–9999) when a completed destination exists |
| `conditional-get` | Supported subset | CLI `get` sends the existing file's modification time as `If-Modified-Since`; a server `304 Not Modified` keeps the local file and still checks an optional SHA-256 |
| `remote-time` (`-R`) | Supported subset | CLI HTTP(S) and HTTP-based Metalink downloads apply a valid HEAD `Last-Modified` value to the finalized file; FTP-family timestamp handling remains unimplemented |
| unknown-size HTTP responses | Supported subset | If HEAD omits `Content-Length` or is unsupported, Fetch streams the body sequentially; range splitting and resume require a known size |
| `max-download-limit` | Supported subset | CLI HTTP(S) and HTTP-based Metalink jobs share one byte-rate scheduler across all range connections; FTP-family rate shaping is rejected explicitly |
| HTTP range response validation | Supported subset | Fetch requires `206 Partial Content`, checks `Content-Range` against the requested interval and any reported total against the probed size, then checks received byte count |
| HTTP mirror version consistency | Supported subset | Uses a strong ETag or Last-Modified value with `If-Range`; persisted range checkpoints are discarded when that validator changes |
| `file-allocation` | Supported subset | CLI `none` avoids pre-sizing; `prealloc` calls `set_len`; OS-specific `falloc` is intentionally rejected |
| RPC `token:` authentication | Supported | `FETCH_RPC_SECRET` or `--rpc-secret` |
| `--input-file` job blocks | Partially supported | multi-URI mirror job lines plus indented relative `out=FILE`; other per-download options fail explicitly |
| `load-cookies` | Supported | explicit Netscape-format cookie file loading for CLI HTTP(S) and Metalink transfers |
| `http-user`, `http-passwd` | Supported | explicit CLI HTTP Basic auth; password may use `FETCH_HTTP_PASSWD` and is never persisted |
| `netrc-path` | Supported subset | explicit CLI `.netrc` with `machine`/`default`, `login`, and `password` for HTTP(S); unsupported grammar fails |
| `max-overall-download-limit`, upload-rate limits | Planned | no cross-download aggregate or upload shaper |
| `file-allocation=falloc` | Planned | `none` and `prealloc` are supported; OS-specific fallocate behavior is not |
| certificate/key and RPC TLS options | Planned | loopback daemon; use TLS proxy |
| FTP/SFTP proxy and SSH key options | Planned | URL credentials only today |
| BitTorrent and Metalink option families | Planned | engine adapters are not full option surfaces |
| XML-RPC | Planned | JSON-RPC/WebSocket only today |

The upstream C++ option handlers remain the source baseline until each row has
fixture-backed Rust behavior and is promoted to Supported.
