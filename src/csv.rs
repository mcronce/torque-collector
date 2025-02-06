use core::str::FromStr;
use std::sync::LazyLock;

use chrono::{DateTime, FixedOffset, NaiveDateTime, Offset, TimeZone, Utc};
use chrono::format::{ParseError, StrftimeItems};
use compact_str::CompactString;
use csv_async::StringRecord;
use timezone_abbreviations::timezone;
use tracing::warn;

static TZ_FINDER: LazyLock<tzf_rs::DefaultFinder> = LazyLock::new(tzf_rs::DefaultFinder::new);

struct RawValues<'a> {
	gps_time: &'a str,
	device_time: &'a str,
	coords: Option<(f64, f64)>
}

#[derive(Debug)]
pub struct DatetimeExtractor {
	gps_idx: usize,
	device_idx: usize,
	lat_long_idx: Option<(usize, usize)>,
}

impl DatetimeExtractor {
	pub fn from_header(header: &StringRecord) -> Result<Self, CreateDatetimeExtractorError> {
		let Some((gps_idx, _)) = header.iter().enumerate().find(|(_, s)| s.trim() == "GPS Time") else {
			return Err(CreateDatetimeExtractorError::GpsTimeNotFound);
		};
		let Some((device_idx, _)) = header.iter().enumerate().find(|(_, s)| s.trim() == "Device Time") else {
			return Err(CreateDatetimeExtractorError::DeviceTimeNotFound);
		};
		let lat_idx = header.iter().enumerate().find_map(|(i, s)| (s.trim() == "Latitude").then_some(i));
		let long_idx = header.iter().enumerate().find_map(|(i, s)| (s.trim() == "Longitude").then_some(i));
		let lat_long_idx = match (lat_idx, long_idx) {
			(Some(lat), Some(long)) => Some((lat, long)),
			_ => None
		};
		Ok(Self { gps_idx, device_idx, lat_long_idx })
	}

	fn get_str_values<'a>(&self, row: &'a StringRecord) -> Result<RawValues<'a>, DatetimeExtractError> {
		let Some(gps_time) = row.get(self.gps_idx) else {
			return Err(DatetimeExtractError::GpsTimeNotFound);
		};
		let Some(device_time) = row.get(self.device_idx) else {
			return Err(DatetimeExtractError::DeviceTimeNotFound);
		};
		let coords = match self.lat_long_idx {
			Some((lat_idx, long_idx)) => match (row.get(lat_idx), row.get(long_idx)) {
				(Some(lat), Some(long)) => match (lat.parse(), long.parse()) {
					(Ok(lat), Ok(long)) => Some((lat, long)),
					(Err(lat_error), Err(long_error)) => {
						warn!(%lat_error, %long_error, lat, long, "Failed to parse latitude and longitude");
						None
					},
					(Err(lat_error), Ok(_)) => {
						warn!(%lat_error, lat, "Failed to parse latitude");
						None
					},
					(Ok(_), Err(long_error)) => {
						warn!(%long_error, long, "Failed to parse longitude");
						None
					}
				},
				_ => None
			},
			None => None
		};
		Ok(RawValues { gps_time, device_time, coords })
	}

	pub fn extract(&self, row: &StringRecord) -> Result<DateTime<Utc>, DatetimeExtractError> {
		let RawValues { gps_time, device_time, coords } = self.get_str_values(row)?;

		let device_time_parsed = parse::device_time(device_time).map_err(DatetimeExtractError::ParseDeviceTime)?;

		let Some(tz) = gps_time.rsplit(' ').nth(1) else {
			return Err(DatetimeExtractError::GpsTimeMalformedNoTimezone(gps_time.to_owned()));
		};
		let offset = match timezone(tz).map(|t| t.iter()).map(|mut t| (t.next(), t.next())) {
			Some((Some(timezone), None)) => {
				let offset_sec = ((timezone.hour_offset as i32 * 60) + timezone.minute_offset as i32) * 60;
				match timezone.sign.is_plus() {
					true => FixedOffset::east_opt(offset_sec).ok_or_else(|| DatetimeExtractError::InvalidOffset(tz.into()))?,
					false => FixedOffset::west_opt(offset_sec).ok_or_else(|| DatetimeExtractError::InvalidOffset(tz.into()))?
				}
			},
			None | Some((None, _)) => return Err(DatetimeExtractError::NoTimezoneFoundByAbbreviation(tz.into())),
			Some((Some(_), Some(_))) => match coords {
				Some((lat, long)) => {
					let gps_time_parsed = parse::gps_time(gps_time)?;
					let tz_finder = &*TZ_FINDER;
					let tzname = tz_finder.get_tz_name(long, lat);
					let tz = chrono_tz::Tz::from_str(tzname).map_err(|_| DatetimeExtractError::NoTimezoneFoundByName((*tzname).into()))?;
					tz.offset_from_local_datetime(&gps_time_parsed).single().ok_or_else(|| DatetimeExtractError::ApplyTimezone(gps_time.to_owned()))?.fix()
				},
				None => return Err(DatetimeExtractError::ManyTimezonesFound(tz.into()))
			}
		};

		let datetime = offset.from_local_datetime(&device_time_parsed).single().ok_or_else(|| DatetimeExtractError::ApplyTimezoneDevice(gps_time.to_owned(), device_time.to_owned()))?;
		Ok(datetime.to_utc())
	}
}

mod parse {
	use chrono::format::{parse, Item, Parsed};

	use super::*;

	const GPS_TIME_FORMAT: StrftimeItems<'static> = StrftimeItems::new("%a %b %d %H:%M:%S %Z %Y");
	static GPS_TIME_PARSER: LazyLock<Vec<Item<'static>>> = LazyLock::new(|| GPS_TIME_FORMAT.parse().unwrap());

	pub(super) fn gps_time(input: &str) -> Result<NaiveDateTime, DatetimeExtractError> {
		let mut parsed = Parsed::default();
		parse(&mut parsed, input, GPS_TIME_PARSER.iter()).map_err(DatetimeExtractError::ParseGpsTime)?;
		parsed.to_naive_datetime_with_offset(0).map_err(DatetimeExtractError::ParseGpsTime)
	}

	#[expect(dead_code)]
	pub(super) fn gps_time_with_offset(input: &str, coordinates: Option<(f64, f64)>) -> Result<DateTime<FixedOffset>, DatetimeExtractError> {
		let datetime = gps_time(input)?;

		let Some(tz) = input.rsplit(' ').nth(1) else {
			return Err(DatetimeExtractError::GpsTimeMalformedNoTimezone(input.to_owned()));
		};
		let offset = match timezone(tz).map(|t| t.iter()).map(|mut t| (t.next(), t.next())) {
			Some((Some(timezone), None)) => {
				let offset_sec = ((timezone.hour_offset as i32 * 60) + timezone.minute_offset as i32) * 60;
				match timezone.sign.is_plus() {
					true => FixedOffset::east_opt(offset_sec).ok_or_else(|| DatetimeExtractError::InvalidOffset(tz.into()))?,
					false => FixedOffset::west_opt(offset_sec).ok_or_else(|| DatetimeExtractError::InvalidOffset(tz.into()))?
				}
			},
			None | Some((None, _)) => return Err(DatetimeExtractError::NoTimezoneFoundByAbbreviation(tz.into())),
			Some((Some(_), Some(_))) => match coordinates {
				Some((lat, long)) => {
					let tz_finder = &*TZ_FINDER;
					let tzname = tz_finder.get_tz_name(long, lat);
					let tz = chrono_tz::Tz::from_str(tzname).map_err(|_| DatetimeExtractError::NoTimezoneFoundByName((*tzname).into()))?;
					tz.offset_from_local_datetime(&datetime).single().ok_or_else(|| DatetimeExtractError::ApplyTimezone(input.to_owned()))?.fix()
				},
				None => return Err(DatetimeExtractError::ManyTimezonesFound(tz.into()))
			}
		};

		let datetime = offset.from_local_datetime(&datetime).single().ok_or_else(|| DatetimeExtractError::ApplyTimezone(input.to_owned()))?;
		Ok(datetime)
	}

	const DEVICE_TIME_FORMAT: StrftimeItems<'static> = StrftimeItems::new("%d-%b-%Y %H:%M:%S%.3f");
	static DEVICE_TIME_PARSER: LazyLock<Vec<Item<'static>>> = LazyLock::new(|| DEVICE_TIME_FORMAT.parse().unwrap());

	pub(super) fn device_time(input: &str) -> Result<NaiveDateTime, ParseError> {
		let mut parsed = Parsed::default();
		parse(&mut parsed, input, DEVICE_TIME_PARSER.iter())?;
		parsed.to_naive_datetime_with_offset(0)
	}
}

#[derive(Debug, thiserror::Error)]
pub enum CreateDatetimeExtractorError {
	#[error("'GPS Time' field not found in CSV header")]
	GpsTimeNotFound,
	#[error("'Device Time' field not found in CSV header")]
	DeviceTimeNotFound
}

#[derive(Debug, thiserror::Error)]
pub enum DatetimeExtractError {
	#[error("No GPS time found")]
	GpsTimeNotFound,
	#[error("Failed to parse GPS time:  {0}")]
	ParseGpsTime(ParseError),
	#[error("No timezone found in GPS date string '{0}'")]
	GpsTimeMalformedNoTimezone(String),
	#[error("No entry found for timezone '{0}', and no coordinates were passed")]
	NoTimezoneFoundByAbbreviation(CompactString),
	#[error("Multiple entries found for timezone '{0}', and no coordinates were passed")]
	ManyTimezonesFound(CompactString),
	#[error("No timezone with name '{0}' found")]
	NoTimezoneFoundByName(CompactString),
	#[error("Timezone '{0}' contained an invalid offset")]
	InvalidOffset(CompactString),
	#[error("Failed to apply timezone in date '{0}'")]
	ApplyTimezone(String),
	#[error("No device time found")]
	DeviceTimeNotFound,
	#[error("Failed to parse device time:  {0}")]
	ParseDeviceTime(ParseError),
	#[error("Failed to apply timezone in '{0}' to '{1}'")]
	ApplyTimezoneDevice(String, String)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn test_extract_sameish_time() {
		let header = StringRecord::from(vec!["GPS Time", "Device Time", "Longitude", "Latitude"]);
		let extractor = DatetimeExtractor::from_header(&header).unwrap();

		let row = StringRecord::from(vec!["Mon Aug 08 13:44:08 EDT 2016", "08-Aug-2016 13:44:06.901", "-75.664391", "39.690839"]);
		let date = extractor.extract(&row).unwrap();

		assert_eq!(date, DateTime::parse_from_rfc3339("2016-08-08T17:44:06.901Z").unwrap().to_utc());
	}
}

