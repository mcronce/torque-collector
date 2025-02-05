use core::pin::Pin;
use std::fs::Metadata;
use std::io::SeekFrom;
use std::os::unix::ffi::OsStringExt;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::SystemTime;

use bytes::{Buf, Bytes, BytesMut};
use camino::{Utf8Path, Utf8PathBuf};
use dav_server::davpath::DavPath;
use dav_server::fs::{DavFile, DavFileSystem, DavMetaData, FsError, FsFuture, FsResult, OpenOptions, ReadDirMeta, FsStream, DavDirEntry};
use futures::stream::Stream;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tracing::{error, instrument};

use crate::csv::BufferedCsv;
mod path;
use path::{DirectoryPath, FilePath, Path};

#[derive(Debug, Clone)]
pub struct Filesystem {
	root: Arc<Utf8Path>,
}

impl Filesystem {
	#[expect(clippy::new_ret_no_self)]
	pub fn new(root: Utf8PathBuf) -> Result<Box<dyn DavFileSystem>, anyhow::Error> {
		let root = root.into();
		Ok(Box::new(Self { root }) as Box<dyn DavFileSystem>)
	}
}

impl DavFileSystem for Filesystem {
	#[instrument(level = "info", skip(self), err)]
	fn open<'a>(&'a self, path: &'a DavPath, options_in: OpenOptions) -> FsFuture<'a, Box<dyn DavFile>> {
		Box::pin(async move {
			let path = FilePath::try_from(path).map_err(|e| {
				error!(error=%e, "Failed to parse file path");
				FsError::NotFound
			})?;
			let full_path = self.root.join(path.as_path_buf());
			let inner = tokio::fs::OpenOptions::new().read(options_in.read).write(options_in.write).append(options_in.append).truncate(options_in.truncate).create(options_in.create).create_new(options_in.create_new).open(&full_path).await?;
			let current_position = match (options_in.append, options_in.truncate) {
				(_, true) => 0,
				(false, false) => 0,
				(true, false) => inner.metadata().await?.len()
			};
			let file = OpenFile {
				inner,
				current_position,
				csv: (options_in.write || options_in.append).then(BufferedCsv::new)
			};
			Ok(Box::new(file) as Box<dyn DavFile>)
		})
	}

	#[instrument(level = "info", skip(self), err)]
	fn read_dir<'a>(&'a self, path: &'a DavPath, meta: ReadDirMeta) -> FsFuture<'a, FsStream<Box<dyn DavDirEntry>>> {
		Box::pin(async move {
			let path = DirectoryPath::try_from(path).map_err(|e| {
				error!(error=%e, "Failed to parse directory path");
				FsError::NotFound
			})?;
			let full_path = self.root.join(path.as_path_buf());
			let inner = tokio::fs::read_dir(&full_path).await?;
			Ok(Box::pin(OpenDirectory(inner)) as FsStream<Box<dyn DavDirEntry>>)
		})
	}

	#[instrument(level = "info", skip(self), err)]
	fn metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
		Box::pin(async move {
			let path = Path::try_from(path).map_err(|e| {
				error!(error=%e, "Failed to parse path");
				FsError::NotFound
			})?;
			let full_path = self.root.join(path.as_path_buf());
			let metadata = tokio::fs::metadata(&full_path).await?;
			Ok(Box::new(FileMetadata(metadata)) as Box<dyn DavMetaData>)
		})
	}

	#[instrument(level = "info", skip(self), err)]
	fn create_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
		Box::pin(async move {
			let path = DirectoryPath::try_from(path).map_err(|e| {
				error!(error=%e, "Failed to parse directory path");
				FsError::NotFound
			})?;
			let full_path = self.root.join(path.as_path_buf());
			tokio::fs::create_dir(&full_path).await?;
			Ok(())
		})
	}
}

#[derive(Debug)]
pub struct OpenFile {
	inner: tokio::fs::File,
	current_position: u64,
	/// Will only be None if we've decided we're not writing to influxdb anymore; we would decide this if the client reads the file or seeks to any position other than the end.
	csv: Option<BufferedCsv>,
}

impl OpenFile {
	async fn write(&mut self, buf: &[u8]) -> Result<(), std::io::Error> {
		self.inner.write_all(buf).await?;
		self.current_position += buf.len() as u64;

		let Some(csv) = self.csv.as_mut() else {
			return Ok(());
		};

		if let Err(error) = csv.write(buf) {
			error!(%error, "CSV fail");
			self.csv = None;
		}

		Ok(())
	}
}

impl DavFile for OpenFile {
	fn metadata(&mut self) -> FsFuture<'_, Box<dyn DavMetaData>> {
		Box::pin(async {
			let metadata = self.inner.metadata().await?;
			Ok(Box::new(FileMetadata(metadata)) as Box<dyn DavMetaData>)
		})
	}

	fn write_buf(&mut self, mut buf: Box<dyn Buf + Send>) -> FsFuture<'_, ()> {
		Box::pin(async move {
			while buf.has_remaining() {
				let chunk = buf.chunk();
				self.write(chunk).await?;
				buf.advance(chunk.len());
			}
			Ok(())
		})
	}

	fn write_bytes(&mut self, buf: Bytes) -> FsFuture<'_, ()> {
		Box::pin(async move {
			self.write(buf.as_ref()).await?;
			Ok(())
		})
	}

	fn read_bytes(&mut self, count: usize) -> FsFuture<'_, Bytes> {
		self.csv = None;
		Box::pin(async move {
			let mut bytes = BytesMut::with_capacity(count);
			let result = self.inner.read(bytes.as_mut()).await?;
			self.current_position += result as u64;
			Ok(bytes.into())
		})
	}

	fn seek(&mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
		Box::pin(async move {
			let meta = self.inner.metadata().await?;
			if self.csv.is_some() { 
				match pos {
					SeekFrom::Start(i) => {
						if meta.len() != i {
							self.csv = None;
						}
					},
					SeekFrom::End(0) => (),
					SeekFrom::End(_) => {
						self.csv = None;
					},
					SeekFrom::Current(i) => {
						if (self.current_position as i64) + i != meta.len() as i64 {
							self.csv = None;
						}
					}
				};
			}
			self.inner.seek(pos).await?;
			self.current_position = match pos {
				SeekFrom::Start(i) => i,
				SeekFrom::End(i) => (meta.len() as i64 - i) as u64,
				SeekFrom::Current(i) => (self.current_position as i64 + i) as u64
			};
			Ok(self.current_position)
		})
	}

	fn flush(&mut self) -> FsFuture<'_, ()> {
		dbg!("flush()");
		Box::pin(async {
			self.inner.flush().await?;
			Ok(())
		})
	}
}

#[derive(Debug)]
pub struct OpenDirectory(tokio::fs::ReadDir);

impl Stream for OpenDirectory {
	type Item = FsResult<Box<dyn DavDirEntry>>;

	fn poll_next(mut self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
		match self.0.poll_next_entry(ctx) {
			Poll::Pending => Poll::Pending,
			Poll::Ready(Ok(Some(entry))) => Poll::Ready(Some(Ok(Box::new(DirEntry(entry)) as Box<dyn DavDirEntry>))),
			Poll::Ready(Ok(None)) => Poll::Ready(None),
			Poll::Ready(Err(e)) => {
				error!(error=%e, "Error reading directory entry");
				Poll::Ready(Some(Err(FsError::GeneralFailure)))
			}
		}
	}
}

#[derive(Debug)]
pub struct DirEntry(tokio::fs::DirEntry);

impl DavDirEntry for DirEntry {
	fn name(&self) -> Vec<u8> {
		self.0.file_name().into_vec()
	}

	fn metadata(&self) -> FsFuture<'_, Box<dyn DavMetaData>> {
		Box::pin(async {
			let metadata = self.0.metadata().await?;
			Ok(Box::new(FileMetadata(metadata)) as Box<dyn DavMetaData>)
		})
	}
}

#[derive(Debug, Clone)]
pub struct FileMetadata(Metadata);

impl DavMetaData for FileMetadata {
	#[inline]
	fn len(&self) -> u64 {
		self.0.len()
	}

	#[inline]
	fn modified(&self) -> FsResult<SystemTime> {
		Ok(self.0.modified()?)
	}

	#[inline]
	fn is_dir(&self) -> bool {
		self.0.is_dir()
	}

	#[inline]
	fn accessed(&self) -> FsResult<SystemTime> {
		Ok(self.0.accessed()?)
	}

	#[inline]
	fn created(&self) -> FsResult<SystemTime> {
		Ok(self.0.created()?)
	}

	/*
	#[inline]
	fn status_changed(&self) -> FsResult<SystemTime> {
		Ok(self.0.st_ctime())
	}
	*/

	#[inline]
	fn executable(&self) -> FsResult<bool> {
		Ok(false)
	}
}

