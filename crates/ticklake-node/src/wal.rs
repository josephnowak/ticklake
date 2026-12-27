//! An optional log on the disk of a node: with it, rows that were received survive a restart of the
//! process or of the machine, before they are published.
//!
//! Records are written in groups, with one sync for all that wait. A record has a checksum, and a
//! damaged end is where the log ends. After an error nothing more goes to that file. A new file starts
//! with each segment, and the old ones are deleted once their rows are published.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Mutex, PoisonError};

use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
use ticklake_core::{Error, Result};
use tokio::sync::oneshot;

use crate::codec::{decode_batches, encode_batches};
use crate::manifest::Position;

#[derive(Clone, Debug)]
pub struct Record {
    pub producer: String,
    pub position: Position,
    pub rows: RecordBatch,
}

#[derive(Serialize, Deserialize)]
struct Header {
    producer: String,
    position: Position,
}

enum Job {
    Write(Vec<u8>, oneshot::Sender<Result<()>>),
    /// Start another file. This one holds all up to the batch.
    Turn(u64),
    Forget(u64),
}

#[derive(Debug)]
pub struct Wal {
    jobs: Mutex<Sender<Job>>,
}

fn failed(error: std::io::Error) -> Error {
    Error::Storage(format!("log: {error}"))
}

/// The log of one table in one life of a node.
pub fn directory(root: &Path, table: &str, instance: u64) -> PathBuf {
    root.join(instance.to_string()).join(ticklake_control::hashed(table))
}

impl Wal {
    pub fn create(directory: &Path) -> Result<Self> {
        fs::create_dir_all(directory).map_err(failed)?;
        let (jobs, receiver) = channel();
        let mut writer = Writer { directory: directory.into(), number: 0, file: None, closed: Vec::new() };
        std::thread::Builder::new().name("ticklake-log".into()).spawn(move || writer.run(&receiver)).map_err(failed)?;
        Ok(Self { jobs: Mutex::new(jobs) })
    }

    fn send(&self, job: Job) -> bool {
        self.jobs.lock().unwrap_or_else(PoisonError::into_inner).send(job).is_ok()
    }

    /// Queue a record, in the order of the calls. The result comes once it is on disk.
    pub fn append(&self, record: &Record) -> Result<impl Future<Output = Result<()>> + use<>> {
        let header = Header { producer: record.producer.clone(), position: record.position };
        let header = serde_json::to_vec(&header).map_err(|error| Error::invalid(error.to_string()))?;
        let rows = encode_batches(std::slice::from_ref(&record.rows))?;
        let mut body = Vec::with_capacity(header.len() + rows.len() + 12);
        body.extend((header.len() as u32).to_le_bytes());
        body.extend(header);
        body.extend(rows);
        let mut framed = Vec::with_capacity(body.len() + 12);
        framed.extend((body.len() as u64).to_le_bytes());
        framed.extend(crc32fast::hash(&body).to_le_bytes());
        framed.extend(body);
        let (done, wait) = oneshot::channel();
        let sent = self.send(Job::Write(framed, done));
        Ok(async move {
            let gone = || Error::Storage("the log has stopped".into());
            if sent { wait.await.map_err(|_| gone())? } else { Err(gone()) }
        })
    }

    pub(crate) fn turn(&self, last: u64) {
        self.send(Job::Turn(last));
    }

    pub(crate) fn forget(&self, last: u64) {
        self.send(Job::Forget(last));
    }
}

struct Writer {
    directory: PathBuf,
    number: u64,
    file: Option<File>,
    /// The files before this one, and the last batch in each.
    closed: Vec<(PathBuf, u64)>,
}

impl Writer {
    fn path(&self) -> PathBuf {
        self.directory.join(format!("{:010}.log", self.number))
    }

    fn run(&mut self, jobs: &Receiver<Job>) {
        let mut broken: Option<Error> = None;
        while let Ok(first) = jobs.recv() {
            let mut waiting = Vec::new();
            let mut data = Vec::new();
            let mut next = Some(first);
            // All that is there goes with one sync. A turn of the file ends the group.
            while let Some(job) = next.take() {
                match job {
                    Job::Write(record, done) => {
                        data.extend(record);
                        waiting.push(done);
                        next = jobs.try_recv().ok();
                    }
                    other => {
                        self.settle(&mut data, &mut waiting, &mut broken);
                        self.turn(other);
                    }
                }
            }
            self.settle(&mut data, &mut waiting, &mut broken);
        }
    }

    fn settle(
        &mut self,
        data: &mut Vec<u8>,
        waiting: &mut Vec<oneshot::Sender<Result<()>>>,
        broken: &mut Option<Error>,
    ) {
        if waiting.is_empty() {
            return;
        }
        let result = match broken {
            Some(error) => Err(error.clone()),
            None => self.write(data),
        };
        // What follows a half written record could not be read again.
        *broken = result.as_ref().err().cloned();
        data.clear();
        for done in waiting.drain(..) {
            let _ = done.send(result.clone());
        }
    }

    fn write(&mut self, data: &[u8]) -> Result<()> {
        if self.file.is_none() {
            let file = OpenOptions::new().create_new(true).append(true).open(self.path()).map_err(failed)?;
            // The name must survive too. Windows cannot open a directory for that.
            #[cfg(unix)]
            File::open(&self.directory).and_then(|directory| directory.sync_all()).map_err(failed)?;
            self.file = Some(file);
        }
        let Some(file) = &mut self.file else { return Ok(()) };
        file.write_all(data).and_then(|()| file.sync_data()).map_err(failed)
    }

    fn turn(&mut self, job: Job) {
        match job {
            Job::Turn(last) => {
                if self.file.take().is_some() {
                    self.closed.push((self.path(), last));
                    self.number += 1;
                }
            }
            Job::Forget(last) => self.closed.retain(|(path, upto)| *upto > last || fs::remove_file(path).is_err()),
            Job::Write(..) => {}
        }
    }
}

/// The records of a log, up to the first that is damaged.
pub fn replay(directory: &Path) -> Result<Vec<Record>> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(failed(error)),
    };
    let mut files: Vec<PathBuf> = entries.map(|entry| Ok(entry.map_err(failed)?.path())).collect::<Result<_>>()?;
    files.sort();
    let mut records = Vec::new();
    for path in files {
        let mut data = Vec::new();
        File::open(&path).and_then(|mut file| file.read_to_end(&mut data)).map_err(failed)?;
        let mut rest = data.as_slice();
        while let Some((record, after)) = read_record(rest) {
            records.push(record);
            rest = after;
        }
        if !rest.is_empty() {
            break; // later files were written after this one was given up
        }
    }
    Ok(records)
}

fn read_record(data: &[u8]) -> Option<(Record, &[u8])> {
    let (length, data) = data.split_first_chunk::<8>()?;
    let (sum, data) = data.split_first_chunk::<4>()?;
    let length = usize::try_from(u64::from_le_bytes(*length)).ok().filter(|&length| length > 0)?;
    let (body, after) = data.split_at_checked(length)?;
    if crc32fast::hash(body) != u32::from_le_bytes(*sum) {
        return None;
    }
    let (size, body) = body.split_first_chunk::<4>()?;
    let (header, rows) = body.split_at_checked(u32::from_le_bytes(*size) as usize)?;
    let header: Header = serde_json::from_slice(header).ok()?;
    let rows = decode_batches(rows.to_vec().into()).ok()?.pop()?;
    Some((Record { producer: header.producer, position: header.position, rows }, after))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Int64Array;

    use super::*;

    fn record(seq: u64) -> Record {
        let values = Arc::new(Int64Array::from(vec![seq as i64; 3]));
        let rows = RecordBatch::try_from_iter([("n", values as arrow_array::ArrayRef)]).unwrap();
        Record { producer: "p".into(), position: Position { epoch: 1, seq, ..Position::default() }, rows }
    }

    fn seqs(directory: &Path) -> Vec<u64> {
        let found = replay(directory).unwrap();
        assert!(found.iter().all(|found| found.rows == record(found.position.seq).rows));
        found.iter().map(|record| record.position.seq).collect()
    }

    #[tokio::test]
    async fn a_log_gives_back_what_was_confirmed() {
        let root = std::env::temp_dir().join(ticklake_store::random_id().unwrap());
        let directory = root.join("t");
        assert!(replay(&directory).unwrap().is_empty());
        let wal = Wal::create(&directory).unwrap();
        for seq in 1..=3 {
            wal.append(&record(seq)).unwrap().await.unwrap();
        }
        wal.turn(3);
        let last = [4, 5].map(|seq| wal.append(&record(seq)).unwrap());
        for done in last {
            done.await.unwrap();
        }
        assert_eq!(seqs(&directory), [1, 2, 3, 4, 5]);
        wal.forget(3);
        wal.append(&record(6)).unwrap().await.unwrap();
        assert_eq!(seqs(&directory), [4, 5, 6]);

        // A damaged end is the end, whether bytes are missing, changed or zero.
        let path = directory.join("0000000001.log");
        let whole = fs::read(&path).unwrap();
        for bad in [whole[..whole.len() - 1].to_vec(), {
            let mut changed = whole.clone();
            *changed.last_mut().unwrap() ^= 1;
            changed
        }] {
            fs::write(&path, bad).unwrap();
            assert_eq!(seqs(&directory), [4, 5]);
        }
        fs::write(&path, [whole, vec![0; 100]].concat()).unwrap();
        assert_eq!(seqs(&directory), [4, 5, 6]);
        drop(wal);
        fs::remove_dir_all(root).unwrap();
    }
}
