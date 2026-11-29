//! Unified streaming input: local file or SFTP remote file.

use anyhow::{anyhow, bail, Context, Result};
use russh::client::{AuthResult, Config, Handle, Handler};
use russh::keys::{PrivateKey, PrivateKeyWithHashAlg, PublicKeyOrCertificate};
use russh_sftp::client::SftpSession;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{AsyncRead, ReadBuf};
use url::Url;

/// NOTE: this accepts any SSH host key. Host-key pinning / known_hosts
/// verification is intentionally left to a future version; use only over a
/// trusted network or an already-verified SFTP endpoint.
pub struct SshHandler;

impl Handler for SshHandler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        _key: &PublicKeyOrCertificate,
    ) -> std::result::Result<bool, Self::Error> {
        Ok(true)
    }
}

#[derive(Debug, Clone)]
pub enum Source {
    Local(PathBuf),
    Sftp {
        host: String,
        port: u16,
        username: String,
        password: Option<String>,
        key_path: Option<PathBuf>,
        key_passphrase: Option<String>,
        remote_path: String,
    },
}

pub struct SourceReader {
    inner: Pin<Box<dyn AsyncRead + Send>>,
    // Keep ssh/sftp session objects alive for as long as the reader is used.
    _sftp: Option<SftpSession>,
    _ssh: Option<Handle<SshHandler>>,
}

impl AsyncRead for SourceReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.inner.as_mut().poll_read(cx, buf)
    }
}

#[derive(Debug, Clone, Default)]
pub struct SftpOptions {
    pub password: Option<String>,
    pub key_path: Option<PathBuf>,
    pub key_passphrase: Option<String>,
}

impl Source {
    /// Basename of the source, used to name the output when SOURCE is a
    /// standalone (non-tar) file.
    pub fn file_name(&self) -> Option<String> {
        match self {
            Source::Local(path) => path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned()),
            Source::Sftp { remote_path, .. } => remote_path
                .split('?')
                .next()
                .and_then(|path| path.rsplit('/').next())
                .filter(|name| !name.is_empty())
                .map(percent_decode),
        }
    }

    /// Parse a local path, `file://` URL or `sftp://` URL.
    pub fn parse(input: &str, sftp_options: &SftpOptions) -> Result<Self> {
        // A Windows path like C:/data/bundle.tar parses as scheme "c" in Url,
        // so only treat inputs containing :// (file://, sftp://) as URLs.
        if !input.contains("://") {
            return Ok(Self::Local(PathBuf::from(input)));
        }
        let url = Url::parse(input).context("invalid source URL")?;
        match url.scheme() {
            "sftp" | "ssh" => {
                let username = if url.username().is_empty() {
                    whoami().context("SFTP URL has no username")?
                } else {
                    percent_decode(url.username())
                };
                let host = url
                    .host_str()
                    .context("SFTP URL is missing a host")?
                    .to_string();
                let port = url.port().unwrap_or(22);
                let remote_path = format!(
                    "{}{}",
                    url.path(),
                    url.query().map(|q| format!("?{}", q)).unwrap_or_default()
                );
                if remote_path.is_empty() || remote_path == "/" {
                    bail!("SFTP URL must point to a file");
                }
                let password = if url.password().is_some() {
                    Some(percent_decode(url.password().unwrap()))
                } else {
                    sftp_options.password.clone()
                };
                Ok(Self::Sftp {
                    host,
                    port,
                    username,
                    password,
                    key_path: sftp_options.key_path.clone(),
                    key_passphrase: sftp_options.key_passphrase.clone(),
                    remote_path,
                })
            }
            "file" => {
                let path = url.to_file_path().map_err(|_| anyhow!("invalid file:// URL"))?;
                Ok(Self::Local(path))
            }
            other => bail!("unsupported source URL scheme: {}", other),
        }
    }

    pub async fn open(self) -> Result<SourceReader> {
        match self {
            Source::Local(path) => {
                let file = tokio::fs::File::open(&path)
                    .await
                    .with_context(|| format!("opening local source {}", path.display()))?;
                Ok(SourceReader {
                    inner: Box::pin(file),
                    _sftp: None,
                    _ssh: None,
                })
            }
            Source::Sftp {
                host,
                port,
                username,
                password,
                key_path,
                key_passphrase,
                remote_path,
            } => {
                let config = Arc::new(Config::default());
                let mut ssh = russh::client::connect(config, (host.as_str(), port), SshHandler)
                    .await
                    .with_context(|| format!("connecting to sftp://{}:{}", host, port))?;

                match key_path {
                    Some(key_path) => {
                        let key = load_private_key(&key_path, key_passphrase.as_deref())?;
                        let auth = ssh
                            .authenticate_publickey(
                                &username,
                                PrivateKeyWithHashAlg::new(Arc::new(key), None),
                            )
                            .await
                            .context("SSH public-key authentication failed")?;
                        if !matches!(auth, AuthResult::Success) {
                            bail!("SSH public-key authentication was rejected");
                        }
                    }
                    None => {
                        let password = password.unwrap_or_default();
                        let auth = ssh
                            .authenticate_password(&username, &password)
                            .await
                            .context("SSH password authentication failed")?;
                        if !matches!(auth, AuthResult::Success) {
                            bail!("SSH password authentication was rejected");
                        }
                    }
                }

                let channel = ssh
                    .channel_open_session()
                    .await
                    .context("opening SSH session channel")?;
                channel
                    .request_subsystem(true, "sftp")
                    .await
                    .context("requesting the sftp subsystem")?;
                let sftp = SftpSession::new(channel.into_stream())
                    .await
                    .context("initializing SFTP session")?;
                let file = sftp
                    .open(&remote_path)
                    .await
                    .with_context(|| format!("opening sftp://{}{}", host, remote_path))?;

                Ok(SourceReader {
                    inner: Box::pin(file),
                    _sftp: Some(sftp),
                    _ssh: Some(ssh),
                })
            }
        }
    }
}

fn load_private_key(path: &Path, passphrase: Option<&str>) -> Result<PrivateKey> {
    let bytes = std::fs::read(path)
        .with_context(|| format!("reading private key {}", path.display()))?;
    let key = if let Ok(text) = std::str::from_utf8(&bytes) {
        PrivateKey::from_openssh(text)
            .or_else(|_| PrivateKey::from_ppk(text, passphrase.map(str::to_string)))
    } else {
        PrivateKey::from_bytes(&bytes)
    }
    .with_context(|| format!("parsing private key {}", path.display()))?;
    if key.is_encrypted() {
        let passphrase = passphrase.context("encrypted private key needs --sftp-key-passphrase")?;
        Ok(key.decrypt(passphrase)?)
    } else {
        Ok(key)
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(a), Some(b)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push(a << 4 | b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

fn whoami() -> Result<String> {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .context("cannot determine local username for SFTP URL")
}
