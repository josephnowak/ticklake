//! An optional log on the disk of a node: with it, rows that were received survive a restart of the
//! process or of the machine, before they are published.
//!
//! Records are written in groups, with one sync for all that wait. A record has a checksum, and a
//! damaged end is where the log ends. After an error nothing more is taken until the shard has published all
//! that it has, and then the log begins again. A new file starts with each segment, and the old ones are deleted
//! once their rows are published.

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

/// What each file begins with. It changes with the format.
const MAGIC: &[u8; 8] = b"TLWAL\x01\0\0";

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
    /// The header of a record, and its rows.
    Write(Vec<u8>, Vec<u8>, oneshot::Sender<Result<()>>),
    /// Start another file. This one holds all up to the batch.
    Turn(u64),
    Forget(u64),
    /// Everything is published: leave what failed behind, and take records again.
    Restart,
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

    /// The rows of a record as `append` takes them. This is most of its work, and needs no lock of whoever calls it.
    pub fn encode(rows: &RecordBatch) -> Result<Vec<u8>> {
        encode_batches(std::slice::from_ref(rows))
    }

    /// Queue a record, in the order of the calls. The result comes once it is on disk.
    pub fn append(
        &self,
        producer: &str,
        position: Position,
        rows: Vec<u8>,
    ) -> Result<impl Future<Output = Result<()>> + use<>> {
        let header = Header { producer: producer.into(), position };
        let header = serde_json::to_vec(&header).map_err(|error| Error::invalid(error.to_string()))?;
        let (done, wait) = oneshot::channel();
        let sent = self.send(Job::Write(header, rows, done));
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

    pub(crate) fn restart(&self) {
        self.send(Job::Restart);
    }
}

fn frame(data: &mut Vec<u8>, header: &[u8], rows: &[u8]) {
    let size = &(header.len() as u32).to_le_bytes()[..];
    let mut sum = crc32fast::Hasher::new();
    [size, header, rows].into_iter().for_each(|part| sum.update(part));
    data.extend(((size.len() + header.len() + rows.len()) as u64).to_le_bytes());
    data.extend(sum.finalize().to_le_bytes());
    [size, header, rows].into_iter().for_each(|part| data.extend(part));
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
                    Job::Write(header, rows, done) => {
                        frame(&mut data, &header, &rows);
                        waiting.push(done);
                        next = jobs.try_recv().ok();
                    }
                    other => {
                        self.settle(&mut data, &mut waiting, &mut broken);
                        if matches!(other, Job::Restart) {
                            broken = None;
                        }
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
        let is_new = self.file.is_none();
        if is_new {
            fs::create_dir_all(&self.directory).map_err(failed)?;
            let file = OpenOptions::new().create_new(true).append(true).open(self.path()).map_err(failed)?;
            // The name must survive too. Windows cannot open a directory for that.
            #[cfg(unix)]
            File::open(&self.directory).and_then(|directory| directory.sync_all()).map_err(failed)?;
            self.file = Some(file);
        }
        let Some(file) = &mut self.file else { return Ok(()) };
        let start: &[u8] = if is_new { MAGIC } else { &[] };
        file.write_all(start).and_then(|()| file.write_all(data)).and_then(|()| file.sync_data()).map_err(failed)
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
            Job::Restart => {
                self.file = None;
                // It may be there although it could not be opened. If it stays, what it has is published.
                let _ = fs::remove_file(self.path());
                self.number += 1;
            }
            Job::Write(..) => {}
        }
    }
}

/// What a log has.
#[derive(Debug, Default)]
pub struct Replayed {
    /// Up to the first record that is damaged. What follows must not count: a producer is told how far it got, and would
    /// never send what is missing in between.
    pub records: Vec<Record>,
    /// Where the damage is, if it can be more than the last write of a process that died, which nobody was told of.
    pub damage: Option<String>,
}

pub fn replay(directory: &Path) -> Result<Replayed> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Replayed::default()),
        Err(error) => return Err(failed(error)),
    };
    let mut files: Vec<PathBuf> = entries.map(|entry| Ok(entry.map_err(failed)?.path())).collect::<Result<_>>()?;
    files.sort();
    let mut found = Replayed::default();
    for (at, path) in files.iter().enumerate() {
        let mut data = Vec::new();
        File::open(path).and_then(|mut file| file.read_to_end(&mut data)).map_err(failed)?;
        let mut rest = data.as_slice();
        match data.split_first_chunk::<8>() {
            Some((magic, records)) if magic == MAGIC => rest = records,
            Some((magic, _)) if magic.starts_with(b"TLWAL") => {
                return Err(Error::invalid(format!("{} is of another version of Ticklake", path.display())));
            }
            _ => {}
        }
        let has_start = rest.len() < data.len();
        while let Some((record, after)) = read_record(rest).filter(|_| has_start) {
            found.records.push(record);
            rest = after;
        }
        if !rest.is_empty() || !has_start {
            // Of the last file only the last write can be incomplete, and then nothing that can be read follows it.
            let hides = has_record_after(rest) || (!has_start && data.get(8..).and_then(read_record).is_some());
            if at + 1 < files.len() || hides {
                let place = data.len() - rest.len();
                found.damage = Some(format!("{} is damaged at byte {place}", path.display()));
            }
            break;
        }
    }
    Ok(found)
}

/// Whether there is a good record after one that is not.
fn has_record_after(mut rest: &[u8]) -> bool {
    loop {
        let Some((length, _)) = rest.split_first_chunk::<8>() else { return false };
        let next = usize::try_from(u64::from_le_bytes(*length)).ok().and_then(|length| length.checked_add(12));
        let Some(after) = next.and_then(|next| rest.get(next..)) else { return false };
        if read_record(after).is_some() {
            return true;
        }
        rest = after;
    }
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

    fn append(wal: &Wal, seq: u64) -> impl Future<Output = Result<()>> + use<> {
        let record = record(seq);
        wal.append(&record.producer, record.position, Wal::encode(&record.rows).unwrap()).unwrap()
    }

    fn seqs(directory: &Path) -> Vec<u64> {
        let found = replay(directory).unwrap().records;
        assert!(found.iter().all(|found| found.rows == record(found.position.seq).rows));
        found.iter().map(|record| record.position.seq).collect()
    }

    #[tokio::test]
    async fn a_log_gives_back_what_was_confirmed() {
        let root = std::env::temp_dir().join(ticklake_store::random_id().unwrap());
        let directory = root.join("t");
        assert!(replay(&directory).unwrap().records.is_empty());
        let wal = Wal::create(&directory).unwrap();
        for seq in 1..=3 {
            append(&wal, seq).await.unwrap();
        }
        wal.turn(3);
        let last = [4, 5].map(|seq| append(&wal, seq));
        for done in last {
            done.await.unwrap();
        }
        assert_eq!(seqs(&directory), [1, 2, 3, 4, 5]);
        wal.forget(3);
        append(&wal, 6).await.unwrap();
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
            assert!(replay(&directory).unwrap().damage.is_none(), "it may be a write that nobody was told of");
        }
        fs::write(&path, [whole, vec![0; 100]].concat()).unwrap();
        assert_eq!(seqs(&directory), [4, 5, 6]);
        drop(wal);
        fs::remove_dir_all(root).unwrap();
    }

    /// Records that were confirmed follow the damage, in the same file or in another one.
    #[tokio::test]
    async fn damage_that_can_hide_records_is_told() {
        let directory = std::env::temp_dir().join(ticklake_store::random_id().unwrap());
        let wal = Wal::create(&directory).unwrap();
        for seq in 1..=3 {
            append(&wal, seq).await.unwrap();
        }
        wal.turn(3);
        append(&wal, 4).await.unwrap();
        let path = directory.join("0000000000.log");
        let whole = fs::read(&path).unwrap();
        assert!(replay(&directory).unwrap().damage.is_none());
        for (at, left) in [(60, 0), (whole.len() / 2, 1), (whole.len() - 1, 2), (0, 0)] {
            let mut bad = whole.clone();
            bad[at] ^= 1;
            fs::write(&path, bad).unwrap();
            let found = replay(&directory).unwrap();
            assert_eq!(found.records.len(), left, "damaged at {at}");
            assert!(found.damage.is_some());
        }
        // The same without another file.
        fs::remove_file(directory.join("0000000001.log")).unwrap();
        let mut bad = whole.clone();
        bad[60] ^= 1;
        fs::write(&path, bad).unwrap();
        assert!(replay(&directory).unwrap().damage.is_some());
        let mut newer = whole;
        newer[5] = 2;
        fs::write(&path, newer).unwrap();
        assert!(matches!(replay(&directory), Err(Error::InvalidRequest(_))));
        drop(wal);
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn after_an_error_it_begins_again_when_it_is_told() {
        let directory = std::env::temp_dir().join(ticklake_store::random_id().unwrap());
        let wal = Wal::create(&directory).unwrap();
        fs::remove_dir(&directory).unwrap();
        fs::write(&directory, "no directory").unwrap();
        assert!(append(&wal, 1).await.is_err());
        fs::remove_file(&directory).unwrap();
        // The disk works again, but the first record is missing.
        assert!(append(&wal, 2).await.is_err());
        wal.restart();
        append(&wal, 3).await.unwrap();
        assert_eq!(seqs(&directory), [3]);
        drop(wal);
        fs::remove_dir_all(directory).unwrap();
    }
}
