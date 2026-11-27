//! Output sink abstraction and its HDFS implementation.
//!
//! `FileWriter` intentionally does not implement `AsyncWrite`; it exposes
//! `write_bytes(Bytes)`. Because all archive decoding is synchronous, driving
//! the async writer with a captured Tokio handle from a `spawn_blocking` thread
//! keeps the whole pipeline streaming without any temporary file.

use anyhow::Result;
use bytes::Bytes;
use hdfs_native::client::WriteOptions;
use hdfs_native::file::FileWriter;
use hdfs_native::Client;
use std::io::{self, Write};
use tokio::runtime::Handle;

/// A streaming destination. Kept as a trait so the decompression pipeline can
/// be tested against an in-memory sink.
pub trait Sink {
    fn create(&self, path: &str, overwrite: bool) -> Result<Box<dyn SinkWriter>>;
}

pub trait SinkWriter: Write {
    /// Finalize the target. For HDFS this is mandatory: without `close()` the
    /// file stays open and its contents are not committed.
    fn close(&mut self) -> Result<()>;
}

pub struct HdfsSink {
    client: Client,
    handle: Handle,
}

impl HdfsSink {
    pub fn new(client: Client, handle: Handle) -> Self {
        Self { client, handle }
    }
}

impl Sink for HdfsSink {
    fn create(&self, path: &str, overwrite: bool) -> Result<Box<dyn SinkWriter>> {
        let options = WriteOptions {
            overwrite,
            create_parent: true,
            ..Default::default()
        };
        let writer = self
            .handle
            .block_on(self.client.create(path, options))?;
        Ok(Box::new(HdfsWriter {
            writer,
            handle: self.handle.clone(),
        }))
    }
}

struct HdfsWriter {
    writer: FileWriter,
    handle: Handle,
}

impl SinkWriter for HdfsWriter {
    fn close(&mut self) -> Result<()> {
        Ok(self.handle.block_on(self.writer.close())?)
    }
}

impl Write for HdfsWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let bytes = Bytes::copy_from_slice(buf);
        self.handle
            .block_on(self.writer.write_bytes(bytes))
            .map_err(|e| io::Error::other(e.to_string()))
    }

    fn flush(&mut self) -> io::Result<()> {
        // Bytes are handed to the DataNode pipeline immediately; `close()`
        // is the operation that finalizes the HDFS file.
        Ok(())
    }
}
