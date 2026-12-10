// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    collections::hash_map::RandomState,
    hash::BuildHasher,
    sync::atomic::{AtomicBool, Ordering},
};

use crate::frames::{EndFrame, FrameEnum, InputTransportMessageFrame};
use futures_util::{stream, Stream, TryStreamExt};
use moq_mux::catalog::hang::Extra;
use serde_json::Value;

use super::MoqError;

pub(super) struct PublishedTranscript {
    stream: moq_mux::json::Stream<Value, Extra>,
    epoch: String,
    next_seq: u64,
}

impl PublishedTranscript {
    pub(super) fn new(
        broadcast: &mut moq_net::broadcast::Producer,
        catalog: &moq_mux::catalog::Producer<Extra>,
        name: &str,
    ) -> Result<Self, MoqError> {
        let track = broadcast.create_track(name, None)?;
        let config = moq_mux::json::Config::default().with_compression(true);
        let stream = catalog.json_stream::<Value>(track, config)?;
        let epoch = new_epoch();
        Ok(Self {
            stream,
            epoch,
            next_seq: 0,
        })
    }

    pub(super) fn append(&mut self, mut record: Value) -> Result<(), MoqError> {
        stamp(&mut record, &self.epoch, self.next_seq)?;
        self.stream.append(&record)?;
        self.next_seq += 1;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<(), MoqError> {
        Ok(self.stream.finish()?)
    }
}

fn new_epoch() -> String {
    format!("{:016x}", RandomState::new().hash_one(()))
}

fn stamp(record: &mut Value, epoch: &str, seq: u64) -> Result<(), MoqError> {
    let obj = record.as_object_mut().ok_or(MoqError::InvalidFrame(
        "MoQ transcript messages must be JSON objects",
    ))?;
    obj.insert("seq".into(), seq.into());
    obj.insert("epoch".into(), epoch.into());
    Ok(())
}

/// Retained only for clients that opt into recovery. Replays preserve the
/// same record objects, including sequence numbers and the original epoch.
pub(super) struct TranscriptHistory {
    epoch: String,
    records: Vec<Value>,
}

impl TranscriptHistory {
    pub(super) fn new() -> Self {
        Self {
            epoch: new_epoch(),
            records: Vec::new(),
        }
    }

    pub(super) fn append(
        &mut self,
        mut value: Value,
        wire: Option<&mut PublishedTranscript>,
    ) -> Result<(), MoqError> {
        stamp(&mut value, &self.epoch, self.records.len() as u64)?;
        let result = if let Some(wire) = wire {
            wire.stream.append(&value).map_err(Into::into)
        } else {
            Ok(())
        };
        self.records.push(value);
        result
    }

    pub(super) async fn replay(&self, wire: &mut PublishedTranscript) -> Result<(), MoqError> {
        for chunk in self.records.chunks(128) {
            for record in chunk {
                wire.stream.append(record)?;
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct ReceivedTranscript {
    epoch: Option<Value>,
    last: Option<u64>,
}

impl ReceivedTranscript {
    pub(super) fn accept(&mut self, mut value: Value) -> Option<Value> {
        let record = value.as_object_mut()?;
        let Some(seq) = record.get("seq") else {
            return Some(value);
        };
        // Legacy peers have no integer sequence and are delivered unmodified.
        if !seq.is_i64() && !seq.is_u64() {
            return Some(value);
        }
        let n = seq.as_u64();
        let epoch = record.remove("epoch").filter(|e| !e.is_null());
        if self.epoch != epoch {
            self.epoch = epoch;
            self.last = None;
        }
        let n = n?;
        if self.last.is_some_and(|last| n <= last) {
            return None;
        }
        self.last = Some(n);
        record.remove("seq");
        Some(value)
    }
}

pub(super) fn incoming_messages<'a>(
    remote: &'a moq_net::broadcast::Consumer,
    track_name: &'a str,
    peer_ending: &'a AtomicBool,
    received: &'a mut ReceivedTranscript,
    seen: Option<&'a tokio::sync::Notify>,
) -> impl Stream<Item = Result<FrameEnum, MoqError>> + 'a {
    stream::once(async move {
        let track = remote.track(track_name)?.subscribe(None).await?;
        let mut compression = moq_json::stream::Config::default();
        compression.compression = moq_json::Compression::Deflate;
        let reader = moq_json::stream::Consumer::<Value>::new(track, compression);
        Ok::<_, MoqError>(stream::try_unfold(
            (reader, received),
            move |(mut reader, seq)| async move {
                while let Some(record) = reader.next().await? {
                    if let Some(seen) = seen {
                        seen.notify_one();
                    }
                    if let Some(value) = seq.accept(record) {
                        if value["label"] == "moq-transport" {
                            if value["type"] == "session-ending" {
                                peer_ending.store(true, Ordering::Relaxed);
                                return Ok(Some((EndFrame::new().into(), (reader, seq))));
                            }
                        } else {
                            let frame = InputTransportMessageFrame::new(value);
                            return Ok(Some((frame.into(), (reader, seq))));
                        }
                    }
                }
                Ok(None)
            },
        ))
    })
    .try_flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn messages_queued_during_an_outage_keep_one_order_and_epoch() {
        let mut history = TranscriptHistory::new();
        history
            .append(json!({"id":"a","seq":55,"epoch":"application"}), None)
            .unwrap();
        assert!(history.append(json!(null), None).is_err());
        history.append(json!({"id":"b"}), None).unwrap();
        assert_eq!(
            history.records,
            vec![
                json!({"id":"a","seq":0,"epoch":history.epoch}),
                json!({"id":"b","seq":1,"epoch":history.epoch}),
            ]
        );
    }

    #[test]
    fn ordered_delivery_across_peer_epochs_and_legacy_records() {
        let mut rx = ReceivedTranscript::default();
        let record = |epoch, seq| json!({"type":"client-ready","epoch":epoch,"seq":seq});
        let message = json!({"type":"client-ready"});
        assert_eq!(rx.accept(record("one", 0)), Some(message.clone()));
        assert_eq!(rx.accept(record("one", 0)), None);
        assert_eq!(rx.accept(record("one", 4)), Some(message.clone()));
        assert_eq!(rx.accept(record("one", 2)), None);
        assert_eq!(rx.accept(record("two", 0)), Some(message.clone()));
        assert_eq!(rx.accept(message.clone()), Some(message));
        assert_eq!(rx.accept(json!({"seq":true})), Some(json!({"seq":true})));
        assert_eq!(rx.accept(record("two", -1)), None);
        assert_eq!(rx.accept(json!(null)), None);
    }
}
