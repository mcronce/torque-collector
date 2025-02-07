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
use futures::stream::{Stream, StreamExt};
use futures::TryFutureExt;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tracing::{error, instrument};

mod path;
use path::{DirectoryPath, FileCategory, FilePath, Path};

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
			if (options_in.write || options_in.append) && !path.is_incoming() {
				error!("Attempted to write to a file not in incoming");
				return Err(FsError::Forbidden);
			}
			let full_path = self.root.join(path.as_path_buf());
			let inner = tokio::fs::OpenOptions::new().read(options_in.read).write(options_in.write).append(options_in.append).truncate(options_in.truncate).create(options_in.create).create_new(options_in.create_new).open(&full_path).await?;
			let file = OpenFile {
				root: self.root.clone(),
				path,
				inner,
				is_incoming: (options_in.write || options_in.append)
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
	root: Arc<Utf8Path>,
	path: FilePath,
	inner: tokio::fs::File,
	is_incoming: bool,
}

impl OpenFile {
	async fn write(&mut self, buf: &[u8]) -> Result<(), std::io::Error> {
		self.inner.write_all(buf).await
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
		self.is_incoming = false;
		Box::pin(async move {
			let mut bytes = BytesMut::with_capacity(count);
			self.inner.read(bytes.as_mut()).await?;
			Ok(bytes.into())
		})
	}

	fn seek(&mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
		Box::pin(async move {
			self.inner.seek(pos).err_into().await
		})
	}

	fn flush(&mut self) -> FsFuture<'_, ()> {
		Box::pin(async {
			self.inner.flush().await?;
			self.inner.sync_all().await?;

			let old_full_path = self.root.join(self.path.as_path_buf());
			self.path.category = FileCategory::Processing;
			let new_full_path = self.root.join(self.path.as_path_buf());
			let Some(new_dir) = new_full_path.parent() else {
				error!(path=%new_full_path, "Couldn't find a parent directory for file; this should be impossible");
				return Err(FsError::GeneralFailure);
			};

			tokio::fs::create_dir_all(new_dir).await?;
			tokio::fs::rename(&old_full_path, &new_full_path).await?;

			let new_file = tokio::fs::File::open(&new_full_path).await?;

			let mut csv = csv_async::AsyncReaderBuilder::new().trim(csv_async::Trim::All).create_reader(new_file);
			let headers = match csv.headers().await {
				Ok(v) => v.clone(),
				Err(error) => {
					error!(path=%new_full_path, %error, "Failed to read headers from CSV");
					return Err(FsError::GeneralFailure);
				}
			};
			let mut records = csv.records();
			while let Some(record) = records.next().await {
				let record = match record {
					Ok(v) => v,
					Err(error) => {
						error!(%error, "Failed to deserialize CSV record");
						continue;
					}
				};
				dbg!(&headers, &record);
			}

			drop(records);
			drop(csv);

			let old_full_path = new_full_path;
			self.path.category = FileCategory::Archived;
			let new_full_path = self.root.join(self.path.as_path_buf());
			let Some(new_dir) = new_full_path.parent() else {
				error!(path=%new_full_path, "Couldn't find a parent directory for file; this should be impossible");
				return Err(FsError::GeneralFailure);
			};

			tokio::fs::create_dir_all(new_dir).await?;
			tokio::fs::rename(&old_full_path, &new_full_path).await?;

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

