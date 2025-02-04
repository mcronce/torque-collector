use core::str::FromStr;

use camino::{Utf8Component, Utf8Path, Utf8PathBuf};
use compact_str::CompactString;
use dav_server::davpath::DavPath;

#[derive(Debug)]
pub enum Path {
	File(FilePath),
	Directory(DirectoryPath)
}

impl TryFrom<&DavPath> for Path {
	type Error = ParsePathError;

	#[inline]
	fn try_from(path: &DavPath) -> Result<Self, Self::Error> {
		match (FilePath::try_from(path), DirectoryPath::try_from(path)) {
			(Ok(inner), _) => Ok(Self::File(inner)),
			(Err(_), Ok(inner)) => Ok(Self::Directory(inner)),
			(Err(_), Err(e)) => Err(e)
		}
	}
}

impl Path {
	pub fn as_path_buf(&self) -> Utf8PathBuf {
		match self {
			Self::File(inner) => inner.as_path_buf(),
			Self::Directory(inner) => inner.as_path_buf()
		}
	}
}

#[derive(Debug)]
pub struct FilePath {
	category: FileCategory,
	vehicle_name: CompactString,
	// TODO:  More detailed file structure for processing/archived files
	filename: CompactString
}

impl FilePath {
	pub fn as_path_buf(&self) -> Utf8PathBuf {
		let mut path = Utf8PathBuf::with_capacity(10 + self.vehicle_name.len() + self.filename.len() + 2);
		path.push(self.category.as_ref());
		path.push(&*self.vehicle_name);
		path.push(&*self.filename);
		path
	}
}

#[derive(Debug, Clone, Copy)]
pub enum FileCategory {
	Incoming,
	Processing,
	Archived
}

impl AsRef<str> for FileCategory {
	#[inline]
	fn as_ref(&self) -> &str {
		match self {
			Self::Incoming => "incoming",
			Self::Processing => "processing",
			Self::Archived => "archived"
		}
	}
}

impl FromStr for FileCategory {
	type Err = ParsePathError;

	#[inline]
	fn from_str(s: &str) -> Result<Self, Self::Err> {
		match s {
			"incoming" => Ok(Self::Incoming),
			"processing" => Ok(Self::Processing),
			"archived" => Ok(Self::Archived),
			s => Err(ParsePathError::Unexpected(s.to_owned(), "'incoming', 'processing', or 'archived'"))
		}
	}
}

impl TryFrom<&DavPath> for FilePath {
	type Error = ParsePathError;

	#[inline]
	fn try_from(path: &DavPath) -> Result<Self, Self::Error> {
		let path: &Utf8Path = path.as_rel_ospath().try_into()?;
		let mut components = path.components();

		let category = match components.next() {
			Some(Utf8Component::Normal(path)) => path.parse()?,
			Some(component) => return Err(ParsePathError::Unexpected(component.to_string(), "category directory")),
			None => return Err(ParsePathError::NoCategory)
		};

		let vehicle_name = match components.next() {
			Some(Utf8Component::Normal(path)) => path,
			Some(component) => return Err(ParsePathError::Unexpected(component.to_string(), "vehicle directory")),
			None => return Err(ParsePathError::NoVehicle)
		};

		let filename = match components.next() {
			Some(Utf8Component::Normal(path)) => path,
			Some(component) => return Err(ParsePathError::Unexpected(component.to_string(), "data file")),
			None => return Err(ParsePathError::NoDataFile)
		};

		if let Some(extra) = components.next() {
			return Err(ParsePathError::Unexpected(extra.to_string(), "end of path"));
		}

		Ok(Self{
			category,
			vehicle_name: vehicle_name.into(),
			filename: filename.into()
		})
	}
}

#[derive(Debug)]
pub struct DirectoryPath {
	category: Option<FileCategory>,
	vehicle_name: Option<CompactString>
}

impl TryFrom<&DavPath> for DirectoryPath {
	type Error = ParsePathError;

	#[inline]
	fn try_from(path: &DavPath) -> Result<Self, Self::Error> {
		let path: &Utf8Path = path.as_rel_ospath().try_into()?;
		let mut components = path.components();

		let category = match components.next() {
			Some(Utf8Component::Normal(path)) => Some(path.parse()?),
			Some(component) => return Err(ParsePathError::Unexpected(component.to_string(), "category directory")),
			None => None
		};

		let vehicle_name = match category.is_some() {
			true => match components.next() {
				Some(Utf8Component::Normal(path)) => Some(path.into()),
				Some(component) => return Err(ParsePathError::Unexpected(component.to_string(), "vehicle directory")),
				None => None
			},
			false => None
		};

		if let Some(extra) = components.next() {
			return Err(ParsePathError::Unexpected(extra.to_string(), "end of path"));
		}

		Ok(Self{
			category, vehicle_name
		})
	}
}

impl DirectoryPath {
	pub fn as_path_buf(&self) -> Utf8PathBuf {
		let cap = self.category.is_some().then_some(10).unwrap_or_default() + self.vehicle_name.as_ref().map(|s| s.len() + 1).unwrap_or_default();
		let mut path = Utf8PathBuf::with_capacity(cap);
		if let Some(category) = self.category {
			path.push(category.as_ref());
			if let Some(vehicle_name) = self.vehicle_name.as_deref() {
				path.push(vehicle_name);
			}
		}
		path
	}
}

#[derive(Debug, thiserror::Error)]
pub enum ParsePathError {
	#[error("Path is not valid UTF-8")]
	InvalidUtf8(#[from] camino::FromPathError),
	#[error("Unexpected '{0}'; expected {1}")]
	Unexpected(String, &'static str),
	#[error("Path is missing a category")]
	NoCategory,
	#[error("Path is missing a vehicle")]
	NoVehicle,
	#[error("Path is missing a data file")]
	NoDataFile
}

