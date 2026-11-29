//! Resolve the Hadoop config directory and `fs.defaultFS` from `core-site.xml`.
//!
//! `hdfs-native` itself loads core-site.xml / hdfs-site.xml from the resolved
//! directory, and when no URL is supplied it connects to `fs.defaultFS`.
//! This module only resolves/validates that directory up front so failures
//! produce a clear message and the effective NameService can be logged.

use anyhow::{bail, Context, Result};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

const HADOOP_CONF_DIR: &str = "HADOOP_CONF_DIR";
const HADOOP_HOME: &str = "HADOOP_HOME";
const DEFAULT_FS: &str = "fs.defaultFS";

/// Explicit config path > `HADOOP_CONF_DIR` > `HADOOP_HOME/etc/hadoop`.
pub fn resolve_conf_dir(explicit: Option<&Path>) -> Result<PathBuf> {
    let dir = explicit
        .map(Path::to_path_buf)
        .or_else(|| env::var_os(HADOOP_CONF_DIR).map(PathBuf::from))
        .or_else(|| {
            env::var_os(HADOOP_HOME).map(|home| PathBuf::from(home).join("etc").join("hadoop"))
        })
        .with_context(|| {
            format!(
                "无法确定 Hadoop 配置目录：请在配置文件的 [hdfs] hadoop_conf_dir 中指定，\
                 或设置环境变量 {}（或 {}）",
                HADOOP_CONF_DIR, HADOOP_HOME
            )
        })?;
    Ok(dir)
}

/// Read and validate `fs.defaultFS` (the default NameService) from core-site.xml.
pub fn default_fs(conf_dir: &Path) -> Result<String> {
    let path = conf_dir.join("core-site.xml");
    let xml = fs::read_to_string(&path)
        .with_context(|| format!("读取 Hadoop 配置 {}", path.display()))?;

    // Hadoop-generated XML may contain a DOCTYPE; allow it while parsing.
    let options = roxmltree::ParsingOptions {
        allow_dtd: true,
        ..Default::default()
    };
    let doc = roxmltree::Document::parse_with_options(&xml, options)
        .with_context(|| format!("解析 Hadoop 配置 {}", path.display()))?;

    for property in doc.descendants().filter(|node| node.has_tag_name("property")) {
        let name = property
            .children()
            .find(|node| node.has_tag_name("name"))
            .and_then(|node| node.text());
        if name != Some(DEFAULT_FS) {
            continue;
        }
        let value = property
            .children()
            .find(|node| node.has_tag_name("value"))
            .and_then(|node| node.text())
            .with_context(|| format!("{} 中 fs.defaultFS 缺少 value", path.display()))?;
        let value = value.trim();
        if value.is_empty() {
            bail!("{} 中 fs.defaultFS 的值为空", path.display());
        }
        if !(value.starts_with("hdfs://") || value.starts_with("viewfs://")) {
            bail!(
                "{} 中 fs.defaultFS = {} 不受支持，应为 hdfs:// 或 viewfs://",
                path.display(),
                value
            );
        }
        return Ok(value.to_string());
    }

    bail!("在 {} 中未找到 fs.defaultFS", path.display())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_default_fs_from_core_site() {
        let dir = env::temp_dir().join(format!("stream-unpack-hdfs-conf-{}", std::process::id()));
        let _ = fs::create_dir_all(&dir);
        let xml = r#"<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
  <property><name>dfs.replication</name><value>3</value></property>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://mycluster</value>
  </property>
</configuration>"#;
        fs::write(dir.join("core-site.xml"), xml).unwrap();
        assert_eq!(default_fs(&dir).unwrap(), "hdfs://mycluster");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_default_fs_is_an_error() {
        let dir = env::temp_dir().join(format!("stream-unpack-hdfs-conf-empty-{}", std::process::id()));
        let _ = fs::create_dir_all(&dir);
        fs::write(dir.join("core-site.xml"), "<configuration></configuration>").unwrap();
        assert!(default_fs(&dir).is_err());
        let _ = fs::remove_dir_all(&dir);
    }
}
