//! Streaming tar container or standalone file -> (gzip | zip | .Z | raw) -> HDFS.
//! Nothing is ever written to the local disk.

use crate::hdfs_sink::Sink;
use anyhow::{bail, Context, Result};
use flate2::read::MultiGzDecoder;
use oxiarc_lzw::z::ZReader;
use std::io::{self, Cursor, Read, Write};
use tracing::{info, warn};
use zip::read::read_zipfile_from_stream;

const PEEK_LEN: usize = 512;
const TAR_MAGIC_OFFSET: usize = 257;
const MAX_COMPRESSION_LAYERS: usize = 4;

#[derive(Debug, Clone)]
pub struct ExtractOptions {
    pub hdfs_target_dir: String,
    pub overwrite: bool,
    pub strip_components: usize,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Stats {
    pub files: u64,
    pub bytes: u64,
}

/// A source after peeling off any outer gzip / Unix-compress layers.
enum Payload {
    Tar(Box<dyn Read>),
    Zip(Box<dyn Read>),
    /// A single file; the String is its HDFS-relative output name.
    Single(Box<dyn Read>, String),
}

/// Runs entirely on a blocking thread; the source reader is a `SyncIoBridge`.
///
/// `source_name` is the basename of SOURCE (local path or SFTP remote path).
/// It is only needed when the input is a standalone file, where it becomes the
/// output file name after removing compression suffixes.
pub fn extract<R: Read + 'static>(
    source: R,
    sink: &dyn Sink,
    options: &ExtractOptions,
    source_name: Option<&str>,
) -> Result<Stats> {
    let provided_name = source_name.is_some();
    // A standalone file lands directly in HDFS_TARGET; only its basename is
    // relevant, so source directories can never leak into HDFS paths.
    let base_name = source_name
        .and_then(|name| name.rsplit(['/', '\\']).next())
        .filter(|name| !name.is_empty())
        .unwrap_or("download")
        .to_string();
    let payload = unwrap_payload(source, base_name, 0)?;

    match payload {
        Payload::Tar(reader) => extract_tar(reader, sink, options),
        Payload::Zip(reader) => {
            let (files, bytes) = extract_zip(reader, "", sink, options)?;
            Ok(Stats { files, bytes })
        }
        Payload::Single(reader, name) => {
            if !provided_name {
                bail!("单文件输入需要能从 SOURCE 推断文件名（例如 /data/table.csv.gz）");
            }
            let rel = safe_relative_path(&name, 0)
                .with_context(|| format!("单文件源文件名不安全或为空: {}", name))?;
            let bytes = write_stream(reader, &rel, sink, options)?;
            info!("单文件写入 {}", rel);
            Ok(Stats { files: 1, bytes })
        }
    }
}

/// Detect the input by magic bytes, peeling gzip / `.Z` layers recursively,
/// and decide whether what remains is a tar container, a zip container or a
/// single file.
fn unwrap_payload<R: Read + 'static>(
    reader: R,
    name: String,
    depth: usize,
) -> Result<Payload> {
    if depth > MAX_COMPRESSION_LAYERS {
        bail!(
            "压缩层超过 {} 层，疑似异常输入",
            MAX_COMPRESSION_LAYERS
        );
    }

    let (head, reader) = peek(reader, PEEK_LEN)?;
    if head.starts_with(&[0x1f, 0x8b]) {
        info!("检测到 gzip 层：{}", name);
        let next = strip_compression_suffix(&name, &["gz", "gzip"]);
        let decoder = MultiGzDecoder::new(reader);
        return unwrap_payload(decoder, next, depth + 1);
    }
    if head.starts_with(&[0x1f, 0x9d]) {
        info!("检测到 Unix compress 层：{}", name);
        let next = strip_compression_suffix(&name, &["z"]);
        // `ZReader` parses the 3-byte header lazily, so a malformed one shows up
        // as an `io::Error` from the first read (inside the recursion below).
        let decoder = ZReader::new(reader);
        return unwrap_payload(decoder, next, depth + 1);
    }
    if is_zip_magic(&head) {
        info!("检测到独立 zip 容器：{}", name);
        return Ok(Payload::Zip(reader));
    }
    if is_tar_header(&head) {
        info!("检测到 tar 容器：{}", name);
        return Ok(Payload::Tar(reader));
    }
    info!("检测到单文件（无容器）：{}", name);
    Ok(Payload::Single(reader, name))
}

/// Read up to `n` bytes for sniffing and replay them together with the rest of
/// the stream. Handles short reads from SFTP / async bridges.
fn peek<R: Read + 'static>(mut reader: R, n: usize) -> io::Result<(Vec<u8>, Box<dyn Read>)> {
    let mut head = vec![0u8; n];
    let mut filled = 0usize;
    while filled < n {
        match reader.read(&mut head[filled..]) {
            Ok(0) => break,
            Ok(count) => filled += count,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    head.truncate(filled);
    let replay: Box<dyn Read> = Box::new(Cursor::new(head.clone()).chain(reader));
    Ok((head, replay))
}

fn is_zip_magic(head: &[u8]) -> bool {
    head.starts_with(b"PK\x03\x04") // local file header
        || head.starts_with(b"PK\x05\x06") // empty archive
        || head.starts_with(b"PK\x07\x08") // spanned archive
}

fn is_tar_header(head: &[u8]) -> bool {
    if head.len() < PEEK_LEN {
        return false;
    }
    // POSIX / GNU tar: "ustar" at byte 257.
    if &head[TAR_MAGIC_OFFSET..TAR_MAGIC_OFFSET + 5] == b"ustar" {
        return true;
    }
    // Old v7 tar has no magic; fall back to validating the header checksum
    // (stored as octal at 148..156, summed with that field as spaces).
    let field = &head[148..156];
    let token = field
        .split(|b| *b == 0 || *b == b' ')
        .next()
        .unwrap_or(&[]);
    let text = match std::str::from_utf8(token) {
        Ok(text) => text,
        Err(_) => return false,
    };
    let expected = match u64::from_str_radix(text.trim(), 8) {
        Ok(value) => value,
        Err(_) => return false,
    };
    let sum: u64 = head
        .iter()
        .enumerate()
        .map(|(i, &b)| if (148..156).contains(&i) { b' ' as u64 } else { b as u64 })
        .sum();
    sum == expected && head[..100].iter().any(|b| *b != 0)
}

fn strip_compression_suffix(name: &str, suffixes: &[&str]) -> String {
    let Some(i) = name.rfind('.') else {
        return name.to_string();
    };
    let (stem, ext) = (&name[..i], &name[i + 1..]);
    if !stem.is_empty() && suffixes.iter().any(|s| ext.eq_ignore_ascii_case(s)) {
        stem.to_string()
    } else {
        name.to_string()
    }
}

fn extract_tar<R: Read>(source: R, sink: &dyn Sink, options: &ExtractOptions) -> Result<Stats> {
    let mut archive = tar::Archive::new(source);
    let mut stats = Stats::default();

    for entry in archive.entries()? {
        let mut entry = entry.context("reading next tar entry")?;
        let raw_name = entry
            .path()
            .context("invalid path in tar entry")?
            .to_string_lossy()
            .into_owned();

        let kind = entry.header().entry_type();
        if !kind.is_file() {
            if kind.is_dir() {
                continue;
            }
            warn!("skipping non-regular tar entry {} ({:?})", raw_name, kind);
            continue;
        }

        let rel = match safe_relative_path(&raw_name, options.strip_components) {
            Some(rel) => rel,
            None => {
                warn!("skipping tar entry with unsafe or empty path: {}", raw_name);
                continue;
            }
        };

        let lower = rel.to_ascii_lowercase();
        if lower.ends_with(".zip") {
            let (files, bytes) = extract_zip(&mut entry, &parent_dir(&rel), sink, options)?;
            stats.files += files;
            stats.bytes += bytes;
        } else if lower.ends_with(".gz") || lower.ends_with(".gzip") {
            let out = strip_compression_suffix(&rel, &["gz", "gzip"]);
            stats.bytes += write_stream(MultiGzDecoder::new(&mut entry), &out, sink, options)?;
            stats.files += 1;
        } else if lower.ends_with(".z") {
            let out = strip_compression_suffix(&rel, &["z"]);
            stats.bytes += write_stream(ZReader::new(&mut entry), &out, sink, options)?;
            stats.files += 1;
        } else {
            stats.bytes += write_stream(&mut entry, &rel, sink, options)?;
            stats.files += 1;
        }
        info!("extracted {}", raw_name);
    }

    Ok(stats)
}

fn extract_zip<R: Read>(
    reader: R,
    base_dir: &str,
    sink: &dyn Sink,
    options: &ExtractOptions,
) -> Result<(u64, u64)> {
    let mut reader = reader;
    let mut count = 0u64;
    let mut total_bytes = 0u64;
    loop {
        let mut file = match read_zipfile_from_stream(&mut reader)
            .context("reading next entry from a zip stream")?
        {
            Some(file) => file,
            None => break,
        };
        if file.is_dir() {
            continue;
        }
        let name = file
            .name()
            .context("invalid file name in nested zip")?
            .into_owned();
        let rel = match safe_relative_path(&name, 0) {
            Some(rel) => rel,
            None => {
                warn!("skipping unsafe zip entry: {}", name);
                continue;
            }
        };
        let full = join_hdfs(base_dir, &rel);
        let n = write_stream(&mut file, &full, sink, options)?;
        total_bytes += n;
        drop(file); // position the underlying reader after this entry
        count += 1;
        info!("  zip: {}", full);
    }
    Ok((count, total_bytes))
}

fn write_stream<R: Read>(
    mut reader: R,
    relative_path: &str,
    sink: &dyn Sink,
    options: &ExtractOptions,
) -> Result<u64> {
    let full_path = join_hdfs(&options.hdfs_target_dir, relative_path);
    let mut writer = sink
        .create(&full_path, options.overwrite)
        .with_context(|| format!("creating output file {}", full_path))?;

    let mut buffer = vec![0u8; 1024 * 1024];
    let mut total = 0u64;
    loop {
        let n = reader
            .read(&mut buffer)
            .with_context(|| format!("decompressing into {}", full_path))?;
        if n == 0 {
            break;
        }
        writer.write_all(&buffer[..n])?;
        total += n as u64;
    }
    writer.close()?;
    Ok(total)
}

fn join_hdfs(base: &str, relative: &str) -> String {
    let relative = relative.trim_start_matches('/');
    let base = base.trim_end_matches('/');
    if base.is_empty() {
        relative.to_string()
    } else {
        format!("{}/{}", base, relative)
    }
}

fn parent_dir(path: &str) -> String {
    match path.rfind('/') {
        Some(i) if i > 0 => path[..i].to_string(),
        _ => String::new(),
    }
}

/// Reject absolute paths and `..`, normalize backslashes, drop `.` and
/// optionally strip leading components. Returns `None` for empty results.
fn safe_relative_path(raw: &str, strip_components: usize) -> Option<String> {
    let normalized = raw.replace('\\', "/");
    if normalized.starts_with('/') {
        return None;
    }
    let parts: Vec<&str> = normalized
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect();
    if parts.iter().any(|p| *p == "..") {
        return None;
    }
    if parts.len() <= strip_components {
        return None;
    }
    Some(parts[strip_components..].join("/"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hdfs_sink::{Sink, SinkWriter};
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::sync::{Arc, Mutex};
    use zip::write::SimpleFileOptions;

    #[derive(Clone, Default)]
    struct MemorySink(Arc<Mutex<HashMap<String, Vec<u8>>>>);

    struct MemoryWriter {
        path: String,
        buffer: Vec<u8>,
        sink: MemorySink,
    }

    impl Write for MemoryWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.buffer.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl SinkWriter for MemoryWriter {
        fn close(&mut self) -> Result<()> {
            self.sink
                .0
                .lock()
                .unwrap()
                .insert(self.path.clone(), self.buffer.clone());
            Ok(())
        }
    }

    impl Sink for MemorySink {
        fn create(&self, path: &str, _overwrite: bool) -> Result<Box<dyn SinkWriter>> {
            Ok(Box::new(MemoryWriter {
                path: path.to_string(),
                buffer: Vec::new(),
                sink: self.clone(),
            }))
        }
    }

    fn options() -> ExtractOptions {
        ExtractOptions {
            hdfs_target_dir: "/out".into(),
            overwrite: false,
            strip_components: 0,
        }
    }

    fn append(tar: &mut tar::Builder<Vec<u8>>, name: &str, data: &[u8]) -> Result<()> {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(&mut header, name, data)?;
        Ok(())
    }

    fn gzip(data: &[u8]) -> Result<Vec<u8>> {
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(data)?;
        gz.finish().map_err(Into::into)
    }

    fn zip_bytes(files: &[(&str, &[u8])]) -> Result<Vec<u8>> {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        for (name, data) in files {
            zip.start_file(*name, SimpleFileOptions::default())?;
            zip.write_all(data)?;
        }
        Ok(zip.finish()?.into_inner())
    }

    #[test]
    fn extracts_tar_containing_gzip_zip_and_z() -> Result<()> {
        let gz_bytes = gzip(b"gzip payload")?;
        let zip_bytes = zip_bytes(&[
            ("inner/a.txt", b"zip payload a"),
            ("inner/b.txt", b"zip payload b"),
        ])?;
        // 0x90 = block mode / maxbits 16; 9-bit code 0x41 = 'A'
        let z_bytes = [0x1f, 0x9d, 0x90, 0x41, 0x00];

        let mut tar = tar::Builder::new(Vec::new());
        append(&mut tar, "root/plain.txt", b"raw payload")?;
        append(&mut tar, "root/hello.txt.gz", &gz_bytes)?;
        append(&mut tar, "root/bundle.zip", &zip_bytes)?;
        append(&mut tar, "root/data.Z", &z_bytes)?;
        let tar_bytes = tar.into_inner()?;

        let sink = MemorySink::default();
        let stats = extract(
            Cursor::new(tar_bytes),
            &sink,
            &options(),
            Some("bundle.tar"),
        )?;

        let files = sink.0.lock().unwrap();
        assert_eq!(stats.files, 5);
        assert_eq!(files["/out/root/plain.txt"], b"raw payload");
        assert_eq!(files["/out/root/hello.txt"], b"gzip payload");
        assert_eq!(files["/out/root/inner/a.txt"], b"zip payload a");
        assert_eq!(files["/out/root/inner/b.txt"], b"zip payload b");
        assert_eq!(files["/out/root/data"], b"A");
        Ok(())
    }

    #[test]
    fn extracts_tar_gz_container() -> Result<()> {
        let mut tar = tar::Builder::new(Vec::new());
        append(&mut tar, "dir/a.txt", b"from tar.gz")?;
        let tar_bytes = tar.into_inner()?;
        let gz_bytes = gzip(&tar_bytes)?;

        let sink = MemorySink::default();
        let stats = extract(
            Cursor::new(gz_bytes),
            &sink,
            &options(),
            Some("bundle.tar.gz"),
        )?;
        assert_eq!(stats.files, 1);
        assert_eq!(sink.0.lock().unwrap()["/out/dir/a.txt"], b"from tar.gz");
        Ok(())
    }

    #[test]
    fn standalone_gzip_uses_source_name() -> Result<()> {
        let gz_bytes = gzip(b"standalone gzip")?;
        let sink = MemorySink::default();
        let stats = extract(
            Cursor::new(gz_bytes),
            &sink,
            &options(),
            Some("data/table.csv.gz"),
        )?;
        assert_eq!(stats.files, 1);
        assert_eq!(stats.bytes, 15);
        assert_eq!(sink.0.lock().unwrap()["/out/table.csv"], b"standalone gzip");
        Ok(())
    }

    #[test]
    fn standalone_z_uses_source_name() -> Result<()> {
        let z_bytes = [0x1f, 0x9d, 0x90, 0x41, 0x00];
        let sink = MemorySink::default();
        let stats = extract(
            Cursor::new(z_bytes),
            &sink,
            &options(),
            Some("archive/report.Z"),
        )?;
        assert_eq!(stats.files, 1);
        assert_eq!(sink.0.lock().unwrap()["/out/report"], b"A");
        Ok(())
    }

    #[test]
    fn standalone_z_round_trips_a_wide_stream() -> Result<()> {
        // Text-like payload long enough to push the code width past 9 bits and
        // make the encoder close (and pad) many eight-code blocks.
        const SRC: &[u8] = b"the quick brown fox jumps over the lazy dog; \
pack my box with five dozen liquor jugs; sphinx of black quartz, judge my vow. ";
        let data: Vec<u8> = (0..20_000).map(|i| SRC[i % SRC.len()]).collect();
        let z_bytes = oxiarc_lzw::z::compress(&data, 16).expect("compress");

        let sink = MemorySink::default();
        let stats = extract(
            Cursor::new(z_bytes),
            &sink,
            &options(),
            Some("dump/report.csv.Z"),
        )?;
        assert_eq!(stats.files, 1);
        assert_eq!(stats.bytes, data.len() as u64);
        let files = sink.0.lock().unwrap();
        assert_eq!(files["/out/report.csv"], data);
        Ok(())
    }

    #[test]
    fn rejects_malformed_z_header() -> Result<()> {
        // maxbits = 31 is outside 9..=16; the header is only parsed on first
        // read, so the failure has to surface while the payload is consumed.
        let z_bytes = [0x1f, 0x9d, 0x9f, 0x41, 0x00];
        let sink = MemorySink::default();
        assert!(extract(Cursor::new(z_bytes), &sink, &options(), Some("bad.Z")).is_err());
        assert!(sink.0.lock().unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn standalone_zip_extracts_entries() -> Result<()> {
        let bytes = zip_bytes(&[("a.txt", b"one"), ("d/b.txt", b"two")])?;
        let sink = MemorySink::default();
        let stats = extract(
            Cursor::new(bytes),
            &sink,
            &options(),
            Some("bundle.zip"),
        )?;
        assert_eq!(stats.files, 2);
        let files = sink.0.lock().unwrap();
        assert_eq!(files["/out/a.txt"], b"one");
        assert_eq!(files["/out/d/b.txt"], b"two");
        Ok(())
    }

    #[test]
    fn standalone_raw_file_is_copied() -> Result<()> {
        let sink = MemorySink::default();
        let stats = extract(
            Cursor::new(b"plain bytes".to_vec()),
            &sink,
            &options(),
            Some("payload/notes.txt"),
        )?;
        assert_eq!(stats.files, 1);
        assert_eq!(sink.0.lock().unwrap()["/out/notes.txt"], b"plain bytes");
        Ok(())
    }

    #[test]
    fn single_file_name_is_sanitized_basename() -> Result<()> {
        let gz_bytes = gzip(b"data")?;
        let sink = MemorySink::default();
        let stats = extract(
            Cursor::new(gz_bytes),
            &sink,
            &options(),
            Some("../../evil.gz"),
        )?;
        assert_eq!(stats.files, 1);
        assert_eq!(sink.0.lock().unwrap()["/out/evil"], b"data");
        Ok(())
    }
}
