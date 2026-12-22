//! Sorts more index keys than fit in memory: sorted runs go to an unnamed temporary file next
//! to the database (the system deletes it even if the process is killed) and are merged.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::error::{Error, Result};

/// Length of an `idx_field` key.
pub(super) const KEY: usize = 81;
pub(super) type FieldKey = [u8; KEY];

fn io(e: std::io::Error) -> Error {
    Error::Storage(format!("temporary file for sorting: {e}"))
}

pub(super) struct Sorter<'a> {
    dir: &'a Path,
    run_len: usize,
    buf: Vec<FieldKey>,
    file: Option<File>,
    /// End of each run in the file, in keys.
    ends: Vec<u64>,
}

impl<'a> Sorter<'a> {
    /// Keeps up to `run_len` keys in memory; `dir` is where the rest goes.
    pub fn new(dir: &'a Path, run_len: usize) -> Self {
        Self {
            dir,
            run_len: run_len.max(1),
            buf: Vec::new(),
            file: None,
            ends: Vec::new(),
        }
    }

    pub fn push(&mut self, key: FieldKey) -> Result<()> {
        if self.buf.len() >= self.run_len {
            self.spill()?;
        }
        self.buf.push(key);
        Ok(())
    }

    fn spill(&mut self) -> Result<()> {
        self.buf.sort_unstable();
        let file = match &mut self.file {
            Some(f) => f,
            None => self
                .file
                .insert(tempfile::tempfile_in(self.dir).map_err(io)?),
        };
        file.write_all(self.buf.as_flattened()).map_err(io)?;
        let start = self.ends.last().copied().unwrap_or(0);
        self.ends.push(start + self.buf.len() as u64);
        self.buf.clear();
        Ok(())
    }

    /// Passes every key to `f` in order.
    pub fn finish(mut self, mut f: impl FnMut(&FieldKey) -> Result<()>) -> Result<()> {
        if self.file.is_none() {
            self.buf.sort_unstable();
            return self.buf.iter().try_for_each(f);
        }
        self.spill()?;
        let Some(mut file) = self.file else {
            return Ok(());
        };
        // The memory of one run, shared by the read buffers of all of them.
        self.buf = Vec::new();
        let chunk = (self.run_len / self.ends.len()).clamp(1, 4096);
        let mut start = 0;
        let mut runs = Vec::with_capacity(self.ends.len());
        let mut heap = BinaryHeap::with_capacity(self.ends.len());
        for end in self.ends {
            let mut run = Run {
                next: start,
                end,
                buf: Vec::new(),
                pos: 0,
            };
            start = end;
            if let Some(k) = run.pop(&mut file, chunk)? {
                heap.push(Reverse((k, runs.len())));
            }
            runs.push(run);
        }
        while let Some(Reverse((key, i))) = heap.pop() {
            f(&key)?;
            if let Some(k) = runs[i].pop(&mut file, chunk)? {
                heap.push(Reverse((k, i)));
            }
        }
        Ok(())
    }
}

/// What is left of one sorted run.
struct Run {
    /// Keys `next..end` of the file are not read yet.
    next: u64,
    end: u64,
    buf: Vec<FieldKey>,
    pos: usize,
}

impl Run {
    fn pop(&mut self, file: &mut File, chunk: usize) -> Result<Option<FieldKey>> {
        if self.pos == self.buf.len() {
            let n = (self.end - self.next).min(chunk as u64);
            if n == 0 {
                return Ok(None);
            }
            self.buf.resize(n as usize, [0; KEY]);
            file.seek(SeekFrom::Start(self.next * KEY as u64))
                .map_err(io)?;
            file.read_exact(self.buf.as_flattened_mut()).map_err(io)?;
            self.next += n;
            self.pos = 0;
        }
        self.pos += 1;
        Ok(Some(self.buf[self.pos - 1]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorts_in_memory_and_through_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let keys: Vec<FieldKey> = (0..1000u32)
            .map(|i| {
                let mut k = [7; KEY];
                k[40..44].copy_from_slice(&i.wrapping_mul(2_654_435_761).to_be_bytes());
                k
            })
            .collect();
        let mut want = keys.clone();
        want.sort_unstable();
        // Runs of one key, uneven runs, exactly one run, all in memory.
        for run_len in [1, 7, 999, 1000, 5000] {
            let mut s = Sorter::new(dir.path(), run_len);
            for k in &keys {
                s.push(*k).unwrap();
            }
            assert_eq!(s.file.is_some(), run_len < 1000);
            let mut got = Vec::new();
            s.finish(|k| {
                got.push(*k);
                Ok(())
            })
            .unwrap();
            assert!(got == want, "run length {run_len}");
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        Sorter::new(dir.path(), 5).finish(|_| panic!()).unwrap();
    }
}
