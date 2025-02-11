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
use futures::TryFutureExt;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tracing::{debug, error, instrument};
use url::Url;

use crate::csv::BufferedCsv;

mod path;
use path::{DirectoryPath, FileCategory, FilePath, Path};

#[derive(Debug, Clone)]
pub struct Filesystem {
	root: Arc<Utf8Path>,
	influxdb: Arc<influxdb::Client>,
}

impl Filesystem {
	#[expect(clippy::new_ret_no_self)]
	pub fn new(root: Utf8PathBuf, mut influxdb_url: Url) -> Result<Box<dyn DavFileSystem>, anyhow::Error> {
		let root = root.into();
		let Some(database) = influxdb_url.path().strip_prefix("/").map(|s| s.to_owned()) else {
			return Err(anyhow::anyhow!("no influxdb database"));
		};
		influxdb_url.set_path("");
		let influxdb_url = influxdb_url.as_str();
		let influxdb_url = influxdb_url.strip_suffix('/').unwrap_or(influxdb_url);
		let influxdb = Arc::new(influxdb::Client::new(influxdb_url, database));
		Ok(Box::new(Self { root, influxdb }) as Box<dyn DavFileSystem>)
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
			let is_incoming = options_in.write || options_in.append;
			if is_incoming && !path.is_incoming() {
				error!("Attempted to write to a file not in incoming");
				return Err(FsError::Forbidden);
			}
			let full_path = self.root.join(path.as_path_buf());
			let inner = tokio::fs::OpenOptions::new().read(options_in.read).write(options_in.write).append(options_in.append).truncate(options_in.truncate).create(options_in.create).create_new(options_in.create_new).open(&full_path).await?;
			let file = OpenFile {
				root: self.root.clone(),
				path,
				file: File::new(is_incoming, inner),
				influxdb: self.influxdb.clone()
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
			let metadata = match tokio::fs::metadata(&full_path).await {
				Ok(v) => v,
				// This is a hack to make FolderSync not consider an upload as having failed; it
				// checks metadata immediately after
				Err(e) if e.kind() == std::io::ErrorKind::NotFound && path.category() == Some(FileCategory::Incoming) => {
					let mut path = path;
					path.set_category(FileCategory::Archived);
					let full_path = self.root.join(path.as_path_buf());
					tokio::fs::metadata(&full_path).await?
				},
				Err(e) => return Err(e.into())
			};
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
struct File {
	inner: FileType
}

#[derive(Debug)]
enum FileType {
	Incoming(BufferedCsv),
	NotIncoming(tokio::fs::File)
}

impl File {
	fn new(is_incoming: bool, file: tokio::fs::File) -> Self {
		let inner = match is_incoming {
			true => FileType::Incoming(BufferedCsv::new(file)),
			false => FileType::NotIncoming(file)
		};
		Self { inner }
	}

	fn convert_to_not_incoming(&mut self) {
		take_mut::take(&mut self.inner, |this| match this {
			FileType::Incoming(csv) => FileType::NotIncoming(csv.into_inner()),
			FileType::NotIncoming(file) => FileType::NotIncoming(file)
		})
	}

	async fn write(&mut self, buf: &[u8], vehicle_name: &str, influxdb: Arc<influxdb::Client>) -> Result<(), std::io::Error> {
		match &mut self.inner {
			FileType::Incoming(inner) => inner.write(buf, vehicle_name, influxdb).await,
			FileType::NotIncoming(inner) => inner.write_all(buf).await
		}
	}

	async fn read(&mut self, buf: &mut [u8]) -> Result<usize, std::io::Error> {
		self.convert_to_not_incoming();
		match &mut self.inner {
			FileType::Incoming(inner) => inner.read(buf).await,
			FileType::NotIncoming(inner) => inner.read(buf).await
		}
	}

	pub async fn seek(&mut self, pos: SeekFrom) -> Result<u64, std::io::Error> {
		self.convert_to_not_incoming(); // TODO:  Conditions
		match &mut self.inner {
			FileType::Incoming(inner) => inner.seek(pos).await,
			FileType::NotIncoming(inner) => inner.seek(pos).await
		}
	}

	pub async fn flush(&mut self, vehicle_name: &str, influxdb: Arc<influxdb::Client>) -> Result<(), std::io::Error> {
		match &mut self.inner {
			FileType::Incoming(inner) => inner.flush(vehicle_name, influxdb).await,
			FileType::NotIncoming(inner) => {
				inner.flush().await?;
				inner.sync_all().await
			}
		}
	}

	async fn metadata(&self) -> Result<Metadata, std::io::Error> {
		match &self.inner {
			FileType::Incoming(inner) => inner.metadata().await,
			FileType::NotIncoming(inner) => inner.metadata().await
		}
	}
}

#[derive(Debug)]
pub struct OpenFile {
	root: Arc<Utf8Path>,
	path: FilePath,
	file: File,
	influxdb: Arc<influxdb::Client>,
}

impl OpenFile {
	async fn write(&mut self, buf: &[u8]) -> Result<(), std::io::Error> {
		self.file.write(buf, self.path.vehicle_name(), self.influxdb.clone()).await
	}
}

impl DavFile for OpenFile {
	fn metadata(&mut self) -> FsFuture<'_, Box<dyn DavMetaData>> {
		Box::pin(async {
			let metadata = self.file.metadata().await?;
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

	fn read_bytes(&mut self, requested_count: usize) -> FsFuture<'_, Bytes> {
		Box::pin(async move {
			let mut bytes = BytesMut::with_capacity(requested_count);
			let actual_count = self.file.read(bytes.as_mut()).await?;
			if actual_count != requested_count {
				debug!(requested_count, actual_count, "Read did not fill buffer");
			}
			Ok(bytes.into())
		})
	}

	fn seek(&mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
		Box::pin(async move {
			self.file.seek(pos).err_into().await
		})
	}

	fn flush(&mut self) -> FsFuture<'_, ()> {
		Box::pin(async {
			self.file.flush(self.path.vehicle_name(), self.influxdb.clone()).await?;

			let old_full_path = self.root.join(self.path.as_path_buf());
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

