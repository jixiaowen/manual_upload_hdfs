//! TOML configuration: everything except SOURCE and HDFS_TARGET lives here.

use crate::crypto::decrypt_stored;
use anyhow::{Context, Result};
use serde::Deserialize;
use std::path::{Path, PathBuf};

/// Runtime configuration loaded from `config.toml` (or `--config <FILE>`).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Config {
    pub general: GeneralConfig,
    pub hdfs: HdfsConfig,
    pub sftp: SftpConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct GeneralConfig {
    /// 显示调试日志（可用 RUST_LOG 覆盖）
    pub verbose: bool,
}

impl Default for GeneralConfig {
    fn default() -> Self {
        Self { verbose: false }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct HdfsConfig {
    /// NameNode URL；当命令行目标已是 hdfs://... 时可省略
    pub namenode: Option<String>,
    /// 覆盖已存在的 HDFS 文件
    pub overwrite: bool,
    /// 丢弃 tar 条目路径开头的 N 层目录
    pub strip_components: usize,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct SftpConfig {
    /// 加密后的密码，形如 enc:v1:BASE64...（由 --encrypt 生成）
    pub password: Option<String>,
    /// 私钥文件路径（OpenSSH PEM 或 PuTTY PPK）
    pub key_path: Option<PathBuf>,
    /// 加密后的私钥口令，形如 enc:v1:BASE64...
    pub key_passphrase: Option<String>,
}

impl Config {
    /// Read, parse and decrypt all secret fields in one step.
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("读取配置文件 {}", path.display()))?;
        let mut config: Self = toml::from_str(&text)
            .with_context(|| format!("解析配置文件 {}", path.display()))?;
        config.decrypt_secrets()?;
        Ok(config)
    }

    fn decrypt_secrets(&mut self) -> Result<()> {
        if let Some(value) = self.sftp.password.take() {
            self.sftp.password = Some(decrypt_stored(&value).context("解密 sftp.password 失败")?);
        }
        if let Some(value) = self.sftp.key_passphrase.take() {
            self.sftp.key_passphrase =
                Some(decrypt_stored(&value).context("解密 sftp.key_passphrase 失败")?);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_minimal_config() {
        let config: Config = toml::from_str("").unwrap();
        assert!(!config.general.verbose);
        assert!(!config.hdfs.overwrite);
        assert_eq!(config.hdfs.strip_components, 0);
        assert!(config.sftp.password.is_none());
    }

    #[test]
    fn parses_full_config() {
        let config: Config = toml::from_str(
            r#"
            [general]
            verbose = true
            [hdfs]
            namenode = "hdfs://nn:9000"
            overwrite = true
            strip_components = 2
            [sftp]
            password = "enc:v1:abc"
            key_path = "/keys/id_ed25519"
            key_passphrase = "enc:v1:def"
            "#,
        )
        .unwrap();
        assert!(config.general.verbose);
        assert_eq!(config.hdfs.namenode.as_deref(), Some("hdfs://nn:9000"));
        assert_eq!(config.hdfs.strip_components, 2);
        assert_eq!(config.sftp.key_path.unwrap(), PathBuf::from("/keys/id_ed25519"));
    }
}
