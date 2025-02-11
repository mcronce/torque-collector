use core::str::FromStr;

use camino::{Utf8Component, Utf8Path, Utf8PathBuf};
use chrono::NaiveDateTime;
use compact_str::{format_compact, CompactString};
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
	pub fn category(&self) -> Option<FileCategory> {
		match self {
			Self::File(inner) => Some(inner.category),
			Self::Directory(inner) => inner.category
		}
	}

	pub fn set_category(&mut self, cat: FileCategory) {
		match self {
			Self::File(inner) => inner.category = cat,
			Self::Directory(inner) => inner.category = Some(cat)
		}
	}

	pub fn as_path_buf(&self) -> Utf8PathBuf {
		match self {
			Self::File(inner) => inner.as_path_buf(),
			Self::Directory(inner) => inner.as_path_buf()
		}
	}
}

#[derive(Debug)]
pub struct FilePath {
	pub category: FileCategory,
	vehicle_name: CompactString,
	date: NaiveDateTime,
}

impl FilePath {
	pub fn as_path_buf(&self) -> Utf8PathBuf {
		//                                       cat   /        vehicle name         /  date .csv
		let mut path = Utf8PathBuf::with_capacity(10 + 1 + self.vehicle_name.len() + 1 + 19 + 4);
		path.push(self.category.as_ref());
		match self.category {
			FileCategory::Incoming => path.push(format!("{}.{}.csv", self.vehicle_name, self.date.format("%Y-%m-%dT%H:%M:%S"))),
			FileCategory::Archived => {
				path.push(&*self.vehicle_name);
				path.push(self.date.format("%Y/%m/%d-%H:%M:%S.csv").to_string());
			}
		}
		path
	}

	pub fn is_incoming(&self) -> bool {
		self.category == FileCategory::Incoming
	}

	pub fn vehicle_name(&self) -> &str {
		self.vehicle_name.as_ref()
	}
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum FileCategory {
	Incoming,
	Archived
}

impl AsRef<str> for FileCategory {
	#[inline]
	fn as_ref(&self) -> &str {
		match self {
			Self::Incoming => "incoming",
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
			"archived" => Ok(Self::Archived),
			s => Err(ParsePathError::Unexpected(s.to_owned(), "'incoming', or 'archived'"))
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

		let (vehicle_name, date) = match category {
			FileCategory::Incoming => match (components.next(), components.next()) {
				(Some(Utf8Component::Normal(vn)), Some(Utf8Component::Normal(filename))) => {
					let Some(stem) = filename.strip_suffix(".csv") else {
						return Err(ParsePathError::NotCsv);
					};
					let date = stem.strip_prefix("trackLog-").unwrap_or(stem);
					let date = NaiveDateTime::parse_from_str(date, "%Y-%b-%d_%H-%M-%S")?;
					(vn, date)
				},
				(Some(Utf8Component::Normal(filename)), None) => {
					let Some(stem) = filename.strip_suffix(".csv") else {
						return Err(ParsePathError::NotCsv);
					};
					let Some((vehicle_name, date)) = stem.rsplit_once('.') else {
						return Err(ParsePathError::MalformedFilename);
					};
					let date = NaiveDateTime::parse_from_str(date, "%Y-%b-%d_%H-%M-%S")?;
					(vehicle_name, date)
				},
				(Some(component), _) => return Err(ParsePathError::Unexpected(component.to_string(), "vehicle directory")),
				(_, Some(component)) => return Err(ParsePathError::Unexpected(component.to_string(), "data file")),
				(None, None) => return Err(ParsePathError::NoVehicle)
			},
			FileCategory::Archived => match (components.next(), components.next(), components.next(), components.next()) {
				(Some(Utf8Component::Normal(vn)), Some(Utf8Component::Normal(year)), Some(Utf8Component::Normal(month)), Some(Utf8Component::Normal(filename))) => {
					let Some(stem) = filename.strip_suffix(".csv") else {
						return Err(ParsePathError::NotCsv);
					};
					let date = NaiveDateTime::parse_from_str(&format_compact!("{year}/{month}/{stem}"), "%Y/%m/%d-%H:%M:%S")?;
					(vn, date)
				},
				(Some(component), _, _, _) => return Err(ParsePathError::Unexpected(component.to_string(), "vehicle directory")),
				(_, Some(component), _, _) => return Err(ParsePathError::Unexpected(component.to_string(), "year directory")),
				(_, _, Some(component), _) => return Err(ParsePathError::Unexpected(component.to_string(), "month directory")),
				(_, _, _, Some(component)) => return Err(ParsePathError::Unexpected(component.to_string(), "data file")),
				(None, None, None, None) => return Err(ParsePathError::NoVehicle)
			}
		};

		if let Some(extra) = components.next() {
			return Err(ParsePathError::Unexpected(extra.to_string(), "end of path"));
		}

		Ok(Self{
			category,
			vehicle_name: vehicle_name.into(),
			date
		})
	}
}

#[derive(Debug)]
pub struct DirectoryPath {
	category: Option<FileCategory>,
	vehicle_name: Option<CompactString>,
	year: Option<CompactString>,
	month: Option<CompactString>,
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

		let year = match vehicle_name.is_some() {
			true => match components.next() {
				Some(Utf8Component::Normal(path)) => Some(path.into()),
				Some(component) => return Err(ParsePathError::Unexpected(component.to_string(), "year directory")),
				None => None
			},
			false => None
		};

		let month = match year.is_some() {
			true => match components.next() {
				Some(Utf8Component::Normal(path)) => Some(path.into()),
				Some(component) => return Err(ParsePathError::Unexpected(component.to_string(), "month directory")),
				None => None
			},
			false => None
		};

		if let Some(extra) = components.next() {
			return Err(ParsePathError::Unexpected(extra.to_string(), "end of path"));
		}

		Ok(Self{
			category, vehicle_name, year, month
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
			if let Some(year) = self.year.as_deref() {
				path.push(year);
			}
			if let Some(month) = self.month.as_deref() {
				path.push(month);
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
	#[error("Filename must end in .csv")]
	NotCsv,
	#[error("Filename must include a vehicle name and a date")]
	MalformedFilename,
	#[error("Filename must include a date formatted as '2016-Aug-08_13-43-47':  {0}")]
	MalformedDate(#[from] chrono::format::ParseError)
}

