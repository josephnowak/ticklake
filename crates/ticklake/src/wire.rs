//! Messages as bytes: a head in JSON, and rows as Arrow IPC behind it.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use ticklake_control::Member;
use ticklake_core::{Error, NodeId, Result, Span};
use ticklake_node::{
    Arrived, NodeState, Position, Progress, Refused, Reply, Request, ShardTail, View, decode_batches, encode_batches,
    encode_rows,
};
use ticklake_table::{Age, Data, FileRef, Piece, Selection};

use crate::access::Identity;

#[derive(Serialize, Deserialize)]
pub(crate) struct Hello {
    pub(crate) secret: String,
    #[serde(default)]
    pub(crate) identity: Option<Identity>,
    /// The newest version of these messages that the client knows, and the oldest one that it still speaks. 0.1.0 says nothing.
    #[serde(default)]
    pub(crate) version: u32,
    #[serde(default)]
    pub(crate) oldest: u32,
}

/// Raise `VERSION` with each change of a message that the last version does not understand, and `OLDEST` when this one stops to
/// understand an old version.
const VERSION: u32 = 1;
const OLDEST: u32 = 0;

impl Hello {
    pub(crate) fn new(secret: &str, identity: Option<Identity>) -> Self {
        Self { secret: secret.into(), identity, version: VERSION, oldest: OLDEST }
    }

    /// Why a node of this version cannot work with this client.
    #[allow(clippy::absurd_extreme_comparisons)] // As long as `OLDEST` is 0.
    pub(crate) fn refusal(&self) -> Option<String> {
        if self.version < OLDEST {
            return Some("this program is too old for the nodes of the lake: update its ticklake".into());
        }
        (self.oldest > VERSION).then(|| "the nodes of the lake are too old for this program: update them first".into())
    }
}

#[derive(Serialize, Deserialize)]
enum Asked {
    Ping { take_load: bool },
    Open { table: String, instance: u64, producer: String, epoch: u64, take_over: bool },
    Append { table: String, instance: u64, producer: String, position: Position },
    Progress { table: String, instance: u64, producer: String, epoch: u64 },
    Flush { table: String },
    Tail { table: String, spans: Vec<(u64, u64)>, selection: Selection, watch: Option<(u64, bool)> },
    Recent { table: String, selection: Selection, last: bool },
    Poll { table: String, token: u64, after: u64, patience_ms: u64 },
    Unwatch { table: String, token: u64 },
    Unclaim { table: String },
    Release { table: String, version: u64, spans: Vec<(u64, u64)> },
    Refresh { table: String },
    Forget { table: String },
    Drop { table: String },
    Join { node: NodeId, member: Member },
    Leave { node: NodeId },
    View { table: Option<String> },
    Ensure { table: String },
    Promote { table: String },
    Maintain { table: String },
}

#[derive(Serialize, Deserialize)]
enum Answered {
    Error(Error),
    Done,
    Refused(Refused),
    Node(NodeState),
    Progress(Progress),
    View(Option<View>),
    Tail {
        writer: Arc<str>,
        node: NodeId,
        instance: u64,
        durable: u64,
        last: u64,
        gone: u64,
        cover: Vec<(u64, Option<i64>, u64)>,
        /// The last batch of each piece, its age, and its files, or none if its rows are the next ones behind.
        pieces: Vec<(u64, Age, Option<Vec<FileRef>>)>,
    },
    Arrived {
        upto: u64,
        lost: bool,
        map: u64,
    },
}

fn odd(error: impl std::fmt::Display) -> Error {
    Error::invalid(format!("message: {error}"))
}

fn pairs(spans: &[Span]) -> Vec<(u64, u64)> {
    spans.iter().map(|span| (span.first(), span.last())).collect()
}

fn spans(pairs: Vec<(u64, u64)>) -> Result<Vec<Span>> {
    pairs.into_iter().map(|(first, last)| Span::new(first, last)).collect()
}

/// The head, and the parts of the body.
type Encoded = (Vec<u8>, Vec<Bytes>);

pub fn write_request(request: Request) -> Result<Encoded> {
    let mut body = Vec::new();
    let asked = match request {
        Request::Ping { take_load } => Asked::Ping { take_load },
        Request::Open { table, instance, producer, epoch, take_over } => {
            Asked::Open { table, instance, producer, epoch, take_over }
        }
        Request::Append { table, instance, producer, position, rows } => {
            body = vec![encode_batches(&[rows])?.into()];
            Asked::Append { table, instance, producer, position }
        }
        Request::Progress { table, instance, producer, epoch } => Asked::Progress { table, instance, producer, epoch },
        Request::Flush { table } => Asked::Flush { table },
        Request::Tail { table, spans, selection, watch } => {
            Asked::Tail { table, spans: pairs(&spans), selection, watch }
        }
        Request::Poll { table, token, after, patience } => {
            Asked::Poll { table, token, after, patience_ms: patience.as_millis() as u64 }
        }
        Request::Recent { table, selection, last } => Asked::Recent { table, selection, last },
        Request::Unwatch { table, token } => Asked::Unwatch { table, token },
        Request::Unclaim { table } => Asked::Unclaim { table },
        Request::Release { table, version, spans } => Asked::Release { table, version, spans: pairs(&spans) },
        Request::Refresh { table } => Asked::Refresh { table },
        Request::Forget { table } => Asked::Forget { table },
        Request::Drop { table } => Asked::Drop { table },
        Request::Join { node, member } => Asked::Join { node, member },
        Request::Leave { node } => Asked::Leave { node },
        Request::View { table } => Asked::View { table },
        Request::Ensure { table } => Asked::Ensure { table },
        Request::Promote { table } => Asked::Promote { table },
        Request::Maintain { table } => Asked::Maintain { table },
    };
    Ok((serde_json::to_vec(&asked).map_err(odd)?, body))
}

pub fn read_request(head: &[u8], body: Bytes) -> Result<Request> {
    Ok(match serde_json::from_slice(head).map_err(odd)? {
        Asked::Ping { take_load } => Request::Ping { take_load },
        Asked::Open { table, instance, producer, epoch, take_over } => {
            Request::Open { table, instance, producer, epoch, take_over }
        }
        Asked::Append { table, instance, producer, position } => {
            let rows = decode_batches(body)?.pop().ok_or_else(|| odd("no rows"))?;
            Request::Append { table, instance, producer, position, rows }
        }
        Asked::Progress { table, instance, producer, epoch } => Request::Progress { table, instance, producer, epoch },
        Asked::Flush { table } => Request::Flush { table },
        Asked::Tail { table, spans: pairs, selection, watch } => {
            Request::Tail { table, spans: spans(pairs)?, selection, watch }
        }
        Asked::Poll { table, token, after, patience_ms } => {
            Request::Poll { table, token, after, patience: Duration::from_millis(patience_ms) }
        }
        Asked::Recent { table, selection, last } => Request::Recent { table, selection, last },
        Asked::Unwatch { table, token } => Request::Unwatch { table, token },
        Asked::Unclaim { table } => Request::Unclaim { table },
        Asked::Release { table, version, spans: pairs } => Request::Release { table, version, spans: spans(pairs)? },
        Asked::Refresh { table } => Request::Refresh { table },
        Asked::Forget { table } => Request::Forget { table },
        Asked::Drop { table } => Request::Drop { table },
        Asked::Join { node, member } => Request::Join { node, member },
        Asked::Leave { node } => Request::Leave { node },
        Asked::View { table } => Request::View { table },
        Asked::Ensure { table } => Request::Ensure { table },
        Asked::Promote { table } => Request::Promote { table },
        Asked::Maintain { table } => Request::Maintain { table },
    })
}

pub fn write_reply(reply: Result<Reply>) -> Result<Encoded> {
    let mut body = Vec::new();
    let answered = match reply {
        Err(error) => Answered::Error(error),
        Ok(Reply::Done) => Answered::Done,
        Ok(Reply::Refused(refused)) => Answered::Refused(refused),
        Ok(Reply::Node(state)) => Answered::Node(state),
        Ok(Reply::Progress(progress)) => Answered::Progress(progress),
        Ok(Reply::View(view)) => Answered::View(view),
        Ok(Reply::Tail(tail)) => {
            let mut batches: Vec<RecordBatch> = Vec::new();
            let mut piece = |piece: Piece| match piece.data {
                Data::Files(files) => (piece.last, piece.age, Some(files)),
                Data::Rows(rows) => {
                    batches.push(rows);
                    (piece.last, piece.age, None)
                }
            };
            let pieces = tail.pieces.into_iter().map(&mut piece).collect();
            body.push(encode_batches(&batches)?.into());
            Answered::Tail {
                pieces,
                writer: tail.writer,
                node: tail.node,
                instance: tail.instance,
                durable: tail.durable,
                last: tail.last,
                gone: tail.gone,
                cover: tail.cover,
            }
        }
        Ok(Reply::Arrived(arrived)) => {
            body = encode_rows(&arrived.rows)?;
            Answered::Arrived { upto: arrived.upto, lost: arrived.lost, map: arrived.map }
        }
    };
    Ok((serde_json::to_vec(&answered).map_err(odd)?, body))
}

pub fn read_reply(head: &[u8], body: Bytes) -> Result<Reply> {
    let answered = serde_json::from_slice(head).map_err(odd)?;
    let batches = if body.is_empty() { Vec::new() } else { decode_batches(body)? };
    Ok(match answered {
        Answered::Error(error) => return Err(error),
        Answered::Done => Reply::Done,
        Answered::Refused(refused) => Reply::Refused(refused),
        Answered::Node(state) => Reply::Node(state),
        Answered::Progress(progress) => Reply::Progress(progress),
        Answered::View(view) => Reply::View(view),
        Answered::Tail { writer, node, instance, durable, last, gone, cover, pieces } => {
            let mut batches = batches.into_iter();
            let mut piece = |(last, age, files): (u64, Age, Option<Vec<FileRef>>)| {
                let data = match files {
                    Some(files) => Data::Files(files),
                    None => Data::Rows(batches.next().ok_or_else(|| odd("rows are missing"))?),
                };
                Ok(Piece { writer: writer.clone(), last, age, data })
            };
            let pieces = pieces.into_iter().map(&mut piece).collect::<Result<_>>()?;
            Reply::Tail(ShardTail { writer, node, instance, pieces, durable, last, gone, cover })
        }
        Answered::Arrived { upto, lost, map } => {
            Reply::Arrived(Arrived { rows: batches.into_iter().map(Into::into).collect(), upto, lost, map })
        }
    })
}
