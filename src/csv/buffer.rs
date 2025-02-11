use std::collections::VecDeque;

#[derive(Debug)]
pub struct LineBuffer {
	buffer: VecDeque<u8>,
	is_eof: bool
}

impl LineBuffer {
	pub fn with_capacity(cap: usize) -> Self {
		Self {
			buffer: VecDeque::with_capacity(cap),
			is_eof: false
		}
	}

	pub fn extend(&mut self, chunk: &[u8]) {
		self.buffer.extend(chunk);
	}

	pub fn set_eof(&mut self) {
		self.is_eof = true;
	}

	pub fn get_line(&mut self) -> Option<Vec<u8>> {
		let mut buffer = Vec::new();
		let did_read = self.next_line(&mut buffer);
		did_read.then_some(buffer)
	}

	#[cfg_attr(not(test), expect(dead_code))]
	pub fn get_batch(&mut self) -> Option<Vec<u8>> {
		let mut buffer = Vec::new();
		let did_read = self.next_batch(&mut buffer);
		did_read.then_some(buffer)
	}

	pub fn next_line(&mut self, buffer: &mut Vec<u8>) -> bool {
		match (self.is_eof, self.buffer.iter().enumerate().find(|(_, &c)| c == b'\n')) {
			(_, Some((idx, _))) => {
				buffer.extend(self.buffer.drain(..=idx));
				!buffer.is_empty()
			},
			(true, None) => {
				buffer.extend(self.buffer.drain(..));
				!buffer.is_empty()
			},
			(false, None) => false
		}
	}

	pub fn next_batch(&mut self, buffer: &mut Vec<u8>) -> bool {
		match (self.is_eof, self.buffer.iter().enumerate().rfind(|(_, &c)| c == b'\n')) {
			(_, Some((idx, _))) => {
				buffer.extend(self.buffer.drain(..=idx));
				!buffer.is_empty()
			},
			(true, None) => {
				buffer.extend(self.buffer.drain(..));
				!buffer.is_empty()
			},
			(false, None) => false
		}
	}
}

#[cfg(test)]
mod test {
	use super::*;

	#[test]
	fn test_lines_simple() {
		let mut buffer = LineBuffer::with_capacity(4096);
		buffer.extend(b"abcd\nefgh\nijkl\n");

		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"abcd\n");
		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"efgh\n");
		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"ijkl\n");
		let line = buffer.get_line();
		assert!(line.is_none());

		buffer.set_eof();

		let line = buffer.get_line();
		assert!(line.is_none());
	}

	#[test]
	fn test_lines_incomplete_line() {
		let mut buffer = LineBuffer::with_capacity(4096);
		buffer.extend(b"abcd\nefgh");

		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"abcd\n");
		let line = buffer.get_line();
		assert!(line.is_none());

		buffer.set_eof();

		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"efgh");
		let line = buffer.get_line();
		assert!(line.is_none());
	}

	#[test]
	fn test_lines_interleaved_reads_and_writes() {
		let mut buffer = LineBuffer::with_capacity(4096);
		buffer.extend(b"abcd\nef");

		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"abcd\n");
		let line = buffer.get_line();
		assert!(line.is_none());

		buffer.extend(b"gh\nijkl\n");

		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"efgh\n");
		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"ijkl\n");
		let line = buffer.get_line();
		assert!(line.is_none());

		buffer.extend(b"1234");
		let line = buffer.get_line();
		assert!(line.is_none());

		buffer.extend(b"\n5678");
		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"1234\n");
		let line = buffer.get_line();
		assert!(line.is_none());

		buffer.set_eof();
		let line = buffer.get_line().unwrap();
		assert_eq!(line, b"5678");
		let line = buffer.get_line();
		assert!(line.is_none());
	}

	#[test]
	fn test_batches_simple() {
		let mut buffer = LineBuffer::with_capacity(4096);
		buffer.extend(b"abcd\nefgh\nijkl\n");

		let line = buffer.get_batch().unwrap();
		assert_eq!(line, b"abcd\nefgh\nijkl\n");
		let line = buffer.get_batch();
		assert!(line.is_none());

		buffer.set_eof();

		let line = buffer.get_batch();
		assert!(line.is_none());
	}

	#[test]
	fn test_batches_incomplete_line() {
		let mut buffer = LineBuffer::with_capacity(4096);
		buffer.extend(b"abcd\nefgh\nijkl");

		let line = buffer.get_batch().unwrap();
		assert_eq!(line, b"abcd\nefgh\n");
		let line = buffer.get_batch();
		assert!(line.is_none());

		buffer.set_eof();

		let line = buffer.get_batch().unwrap();
		assert_eq!(line, b"ijkl");
		let line = buffer.get_batch();
		assert!(line.is_none());
	}

	#[test]
	fn test_batches_interleaved_reads_and_writes() {
		let mut buffer = LineBuffer::with_capacity(4096);
		buffer.extend(b"abcd\nefgh\nij");

		let line = buffer.get_batch().unwrap();
		assert_eq!(line, b"abcd\nefgh\n");
		let line = buffer.get_batch();
		assert!(line.is_none());

		buffer.extend(b"kl\nmnop\n");

		let line = buffer.get_batch().unwrap();
		assert_eq!(line, b"ijkl\nmnop\n");
		let line = buffer.get_batch();
		assert!(line.is_none());

		buffer.extend(b"1234");
		let line = buffer.get_batch();
		assert!(line.is_none());

		buffer.extend(b"\n5678\n9999");
		let line = buffer.get_batch().unwrap();
		assert_eq!(line, b"1234\n5678\n");
		let line = buffer.get_batch();
		assert!(line.is_none());

		buffer.set_eof();
		let line = buffer.get_batch().unwrap();
		assert_eq!(line, b"9999");
		let line = buffer.get_batch();
		assert!(line.is_none());
	}
}

