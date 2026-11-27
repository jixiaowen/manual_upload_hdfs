//! Streaming tar -> (gzip | zip | .Z | raw) -> HDFS extraction pipeline.
//! Nothing is ever written to the local disk.

use crate::hdfs_sink::Sink;
use crate::lzw::ZDecoder;
use anyhow::{Context, Result};
use flate2::read::MultiGzDecoder;
use std::io::{BufRead, BufReader, Read, Write};
use tracing::{info, warn};
use zip::read::read_zipfile_from_stream;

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

/// Runs entirely on a blocking thread; the source reader is a `SyncIoBridge`.
pub fn extract<R: Read + 'static>(
    source: R,
    sink: &dyn Sink,
    options: &ExtractOptions,
) -> Result<Stats> {
    let mut probe = BufReader::with_capacity(256 * 1024, source);

    // Optional outer compression: tar.gz / tar.Z are common in practice.
    let magic = {
        let head = probe.fill_buf()?;
        let mut m = [0u8; 2];
        let n = head.len().min(2);
        m[..n].copy_from_slice(&head[..n]);
        m
    };
    let source: Box<dyn Read> = if magic == [0x1f, 0x8b] {
        info!("outer gzip layer detected");
        let mut inner = BufReader::with_capacity(256 * 1024, MultiGzDecoder::new(probe));
        let head = inner.fill_buf()?;
        if head.len() >= 2 && head[0] == 0x1f && head[1] == 0x9d {
            Box::new(ZDecoder::new(inner)?)
        } else {
            Box::new(inner)
        }
    } else if magic == [0x1f, 0x9d] {
        info!("outer Unix compress layer detected");
        Box::new(ZDecoder::new(probe)?)
    } else {
        Box::new(probe)
    };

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
            let out = strip_suffix(&rel);
            stats.bytes += write_stream(MultiGzDecoder::new(&mut entry), &out, sink, options)?;
            stats.files += 1;
        } else if lower.ends_with(".z") {
            let out = strip_suffix(&rel);
            stats.bytes += write_stream(ZDecoder::new(&mut entry)?, &out, sink, options)?;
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
            .context("reading next entry from a zip inside the tar")?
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

fn strip_suffix(path: &str) -> String {
    let (stem, suffix) = match path.rfind('.') {
        Some(i) => (&path[..i], &path[i + 1..]),
        None => return path.to_string(),
    };
    if suffix.eq_ignore_ascii_case("gz")
        || suffix.eq_ignore_ascii_case("gzip")
        || suffix.eq_ignore_ascii_case("z")
    {
        stem.to_string()
    } else {
        path.to_string()
    }
}

/// Reject absolute paths and `..`, normalize backslashes, drop `.` and
/// optionally strip leading components. Returns `None` for empty results.
fn safe_relative_path(raw: &str, strip_components: usize) -> Option<String> {
    if raw.starts_with('/') || raw.contains("..") {
        return None;
    }
    let normalized = raw.replace('\\', "/");
    let parts: Vec<&str> = normalized
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect();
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

    fn append(tar: &mut tar::Builder<Vec<u8>>, name: &str, data: &[u8]) -> Result<()> {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(&mut header, name, data)?;
        Ok(())
    }

    #[test]
    fn extracts_tar_containing_gzip_zip_and_z() -> Result<()> {
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(b"gzip payload")?;
        let gz_bytes = gz.finish()?;

        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        zip.start_file("inner/a.txt", SimpleFileOptions::default())?;
        zip.write_all(b"zip payload a")?;
        zip.start_file("inner/b.txt", SimpleFileOptions::default())?;
        zip.write_all(b"zip payload b")?;
        let zip_bytes = zip.finish()?.into_inner();

        // 0x90 = block mode / maxbits 16; 9-bit code 0x41 = 'A'
        let z_bytes = [0x1f, 0x9d, 0x90, 0x41, 0x00];

        let mut tar = tar::Builder::new(Vec::new());
        append(&mut tar, "root/plain.txt", b"raw payload")?;
        append(&mut tar, "root/hello.txt.gz", &gz_bytes)?;
        append(&mut tar, "root/bundle.zip", &zip_bytes)?;
        append(&mut tar, "root/data.Z", &z_bytes)?;
        let tar_bytes = tar.into_inner()?;

        let sink = MemorySink::default();
        let options = ExtractOptions {
            hdfs_target_dir: "/out".into(),
            overwrite: false,
            strip_components: 0,
        };
        let stats = extract(Cursor::new(tar_bytes), &sink, &options)?;

        let files = sink.0.lock().unwrap();
        assert_eq!(stats.files, 5);
        assert_eq!(files["/out/root/plain.txt"], b"raw payload");
        assert_eq!(files["/out/root/hello.txt"], b"gzip payload");
        assert_eq!(files["/out/root/inner/a.txt"], b"zip payload a");
        assert_eq!(files["/out/root/inner/b.txt"], b"zip payload b");
        assert_eq!(files["/out/root/data"], b"A");
        Ok(())
    }
}
