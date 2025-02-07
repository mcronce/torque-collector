use core::num::ParseFloatError;

use chrono::{DateTime, Utc};
use influxdb::InfluxDbWriteable;

#[derive(Debug, InfluxDbWriteable)]
pub struct Metric<'a> {
	time: DateTime<Utc>,
	#[influxdb(tag)]
	vehicle_name: &'a str,
	#[influxdb(tag)]
	metric_name: &'a str,
	value: f64
}

impl<'a> Metric<'a> {
	pub fn new(time: DateTime<Utc>, vehicle_name: &'a str, metric_name: &'a str, value: &str) -> Result<Option<Self>, ParseFloatError> {
		let value = match value {
			"-" => return Ok(None),
			s => s.parse()?
		};
		Ok(Some(Self { time, vehicle_name, metric_name, value }))
	}
}

