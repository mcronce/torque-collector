use std::io::Cursor;
use std::io::Write;

use anyhow::Context;

#[derive(Debug)]
pub struct BufferedCsv {
	inner: csv::Reader<Cursor<Vec<u8>>>,
	buffered_line: Vec<u8>
}

impl BufferedCsv {
	pub fn new() -> Self {
		Self{
			inner: csv::Reader::from_reader(Cursor::new(Vec::with_capacity(32768))),
			buffered_line: Vec::with_capacity(1024)
		}
	}

	pub fn write(&mut self, buf: &[u8]) -> Result<(), anyhow::Error> {
		let save_last_line = !(buf.ends_with(b"\r") || buf.ends_with(b"\n"));

		let Some((first_line, rest)) = buf.split_once(|b| b.is_newline()) else {
			if save_last_line {
				self.buffered_line.extend_from_slice(buf);
			} else {
				self.inner.get_mut().write_all(self.buffered_line.as_ref()).context("Failed to write buffered line to CSV cursor")?;
				self.buffered_line.clear();
				self.inner.get_mut().write_all(buf).context("Failed to write whole buffer to CSV cursor")?;
			}
			return Ok(());
		};

		self.inner.get_mut().write_all(self.buffered_line.as_ref()).context("Failed to write buffered line to CSV cursor")?;
		self.buffered_line.clear();
		self.inner.get_mut().write_all(first_line).context("Failed to write first line to CSV cursor")?;

		let Some((rest, last_line)) = rest.rsplit_once(|b| b.is_newline()) else {
			if save_last_line {
				self.buffered_line.extend_from_slice(rest);
			} else {
				self.inner.get_mut().write_all(self.buffered_line.as_ref()).context("Failed to write buffered line to CSV cursor")?;
				self.buffered_line.clear();
				self.inner.get_mut().write_all(rest).context("Failed to write buffer except first line to CSV cursor")?;
			}
			return Ok(());
		};

		self.inner.get_mut().write_all(self.buffered_line.as_ref()).context("Failed tow rite buffered line to CSV cursor")?;
		self.buffered_line.clear();
		self.inner.get_mut().write_all(rest).context("Failed to write mid buffer to CSV cursor")?;

		if save_last_line {
			self.buffered_line.extend_from_slice(last_line);
		} else {
			self.inner.get_mut().write_all(last_line).context("Failed to write last line to CSV cursor")?;
		}

		Ok(())
	}
}

trait IsNewline {
	fn is_newline(&self) -> bool;
}

impl IsNewline for u8 {
	#[inline]
	fn is_newline(&self) -> bool {
		*self == b'\r' || *self == b'\n'
	}
}

