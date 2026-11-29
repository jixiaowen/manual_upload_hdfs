mod config;
mod crypto;
mod hadoop_conf;
mod hdfs_sink;
mod lzw;
mod pipeline;
mod source;

use anyhow::{bail, Context, Result};
use clap::Parser;
use config::Config;
use hdfs_native::ClientBuilder;
use hdfs_sink::HdfsSink;
use pipeline::{extract, ExtractOptions};
use source::{SftpOptions, Source};
use std::io::Read;
use std::path::PathBuf;
use std::pin::Pin;
use tokio::runtime::Handle;
use tokio_util::io::SyncIoBridge;
use tracing::info;
use url::Url;

#[derive(Parser, Debug)]
#[command(
    name = "stream-unpack-hdfs",
    version,
    about = "Stream a local or SFTP tar archive straight into HDFS (no local disk spooling).\n\
             All options except SOURCE and HDFS_TARGET are read from the TOML config file."
)]
struct Args {
    /// 源压缩包：<本地路径> | file://... | sftp://[user@]host[:port]/path
    #[arg(value_name = "SOURCE")]
    source: Option<String>,

    /// HDFS 目标目录，例如 /user/data/out（也可写 hdfs://<nameservice>/user/data/out）
    #[arg(value_name = "HDFS_TARGET")]
    target: Option<String>,

    /// 配置文件路径（默认当前目录下的 config.toml）
    #[arg(short, long, env = "STREAM_UNPACK_CONFIG", default_value = "config.toml")]
    config: PathBuf,

    /// [工具] 生成新的主密钥，写入环境变量 STREAM_UNPACK_KEY
    #[arg(long)]
    gen_key: bool,

    /// [工具] 加密一个字符串并输出 enc:v1: 密文；传 "-" 时从标准输入读取
    #[arg(long, value_name = "TEXT")]
    encrypt: Option<String>,
}

fn main() -> Result<()> {
    let args = Args::parse();

    // Utility modes never touch HDFS or the config file.
    if args.gen_key {
        println!("{}", crypto::generate_key()?);
        return Ok(());
    }
    if let Some(text) = &args.encrypt {
        let plaintext = if text == "-" {
            let mut buf = String::new();
            std::io::stdin()
                .read_to_string(&mut buf)
                .context("reading plaintext from stdin")?;
            buf.trim_end_matches(['\r', '\n']).to_string()
        } else {
            text.clone()
        };
        println!("{}", crypto::encrypt(&plaintext)?);
        return Ok(());
    }

    let source = args
        .source
        .clone()
        .context("缺少 SOURCE 参数：源本地路径或 sftp:// URL")?;
    let target = args
        .target
        .clone()
        .context("缺少 HDFS_TARGET 参数：HDFS 目标目录")?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(run(source, target, &args.config))
}

async fn run(source: String, target: String, config_path: &PathBuf) -> Result<()> {
    let config = Config::load(config_path)?;
    init_tracing(config.general.verbose);

    let conf_dir = hadoop_conf::resolve_conf_dir(config.hdfs.hadoop_conf_dir.as_deref())?;
    let default_fs = hadoop_conf::default_fs(&conf_dir)?;
    let target_dir = parse_hdfs_target(&target)?;
    info!(
        "Hadoop 配置目录: {}, fs.defaultFS: {}, 目标: {}",
        conf_dir.display(),
        default_fs,
        target_dir
    );

    // No with_url(): hdfs-native reads fs.defaultFS from core-site.xml in the
    // resolved config directory, so NameService/HA failover comes from Hadoop config.
    let mut builder = ClientBuilder::new()
        .with_config_dir(conf_dir.to_string_lossy().into_owned());
    if let Some(principal) = &config.kerberos.principal {
        builder = builder.with_kerberos_principal(principal.clone());
    }
    if let Some(keytab) = &config.kerberos.keytab {
        builder = builder.with_kerberos_keytab(keytab.to_string_lossy().into_owned());
    }
    if let Some(cache) = &config.kerberos.cache {
        builder = builder.with_kerberos_cache(cache.clone());
    }
    info!("HDFS 使用 Kerberos 认证");
    let client = builder
        .build_async()
        .await
        .context("创建 HDFS 客户端（Kerberos）失败")?;

    let sftp_options = SftpOptions {
        password: config.sftp.password.clone(),
        key_path: config.sftp.key_path.clone(),
        key_passphrase: config.sftp.key_passphrase.clone(),
    };
    let source = Source::parse(&source, &sftp_options)?;
    let source_name = source.file_name();
    let reader = source.open().await?;

    // `Handle::current()` is only valid inside the runtime; capture it here and
    // pass it to the blocking extraction task.
    let handle = Handle::current();
    let bridge = SyncIoBridge::new_with_handle(
        Box::pin(reader) as Pin<Box<dyn tokio::io::AsyncRead + Send>>,
        handle.clone(),
    );
    let options = ExtractOptions {
        hdfs_target_dir: target_dir,
        overwrite: config.hdfs.overwrite,
        strip_components: config.hdfs.strip_components,
    };

    let sink = HdfsSink::new(client, handle);
    let stats = tokio::task::spawn_blocking(move || {
        extract(bridge, &sink, &options, source_name.as_deref())
    })
    .await
    .context("extraction task panicked")??;

    println!(
        "完成：写入 {} 个文件，共 {} 字节到 HDFS",
        stats.files, stats.bytes
    );
    Ok(())
}

/// Only the path part of HDFS_TARGET is used; the NameService always comes
/// from `fs.defaultFS` in core-site.xml (not from the CLI or config file).
fn parse_hdfs_target(target: &str) -> Result<String> {
    if let Ok(url) = Url::parse(target) {
        if url.scheme() == "hdfs" || url.scheme() == "viewfs" {
            let path = url.path();
            if path.is_empty() || path == "/" {
                bail!("HDFS_TARGET 必须包含目录路径，不能只是 nameservice 地址");
            }
            return Ok(path.to_string());
        }
        bail!("HDFS_TARGET 只支持绝对路径或 hdfs:// / viewfs:// URL");
    }
    if !target.starts_with('/') {
        bail!("HDFS 目标路径必须是绝对路径（以 / 开头）");
    }
    Ok(target.to_string())
}

#[cfg(test)]
mod tests {
    use super::parse_hdfs_target;

    #[test]
    fn target_keeps_only_path() {
        assert_eq!(parse_hdfs_target("/user/out").unwrap(), "/user/out");
        assert_eq!(
            parse_hdfs_target("hdfs://mycluster/user/out").unwrap(),
            "/user/out"
        );
        assert!(parse_hdfs_target("hdfs://mycluster").is_err());
        assert!(parse_hdfs_target("relative/path").is_err());
    }
}

fn init_tracing(verbose: bool) {
    let level = if verbose { "debug" } else { "info" };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level)),
        )
        .with_target(false)
        .init();
}
