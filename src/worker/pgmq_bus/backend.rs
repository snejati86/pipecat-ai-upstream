// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{io, sync::Arc};
use tokio_postgres::{Client, Row};

use super::{prefix, wire, PgmqWorkerError};

pub(super) enum Backend {
    Direct {
        client: Arc<Client>,
        prefix: String,
    },
    Isolated {
        reader: Arc<Client>,
        writer: Arc<Client>,
        channel: String,
    },
}

impl Backend {
    pub fn direct(client: Arc<Client>, channel: &str) -> Self {
        Self::Direct {
            client,
            prefix: prefix(channel),
        }
    }

    pub fn isolated(
        reader: Arc<Client>,
        writer: Arc<Client>,
        channel: &str,
    ) -> Result<Self, PgmqWorkerError> {
        if Arc::ptr_eq(&reader, &writer) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "isolated PGMQ needs separate reader and publisher connections",
            )
            .into());
        }
        Ok(Self::Isolated {
            reader,
            writer,
            channel: channel.into(),
        })
    }

    pub async fn join(&self) -> Result<String, PgmqWorkerError> {
        match self {
            Self::Direct { client, prefix } => {
                let suffix = rand::random::<u64>() & 0xffff_ffff_ffff;
                let name = format!("{prefix}{suffix:012x}");
                client.execute("SELECT pgmq.create($1)", &[&name]).await?;
                Ok(name)
            }
            Self::Isolated {
                writer, channel, ..
            } => {
                let row = writer
                    .query_one("SELECT public.bus_join($1)", &[channel])
                    .await?;
                let name: String = row.try_get(0)?;
                if name.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "bus_join returned an empty queue name",
                    )
                    .into());
                }
                Ok(name)
            }
        }
    }

    pub async fn publish(&self, queue: &str, message: &str) -> Result<(), PgmqWorkerError> {
        match self {
            Self::Direct { client, prefix } => {
                let peers = client.query(
                    "SELECT queue_name FROM pgmq.list_queues() WHERE starts_with(queue_name, $1)", &[prefix],
                ).await?;
                for peer in peers {
                    let name: &str = peer.try_get(0)?;
                    let suffix = &name[prefix.len()..];
                    if suffix.len() != 12 || !suffix.bytes().all(|b| b.is_ascii_hexdigit()) {
                        continue;
                    }
                    if let Err(err) = client
                        .execute("SELECT pgmq.send($1, $2::text::jsonb)", &[&name, &message])
                        .await
                    {
                        // A peer can close its queue between discovery and send.
                        if err.code() != Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE) {
                            return Err(err.into());
                        }
                    }
                }
            }
            Self::Isolated {
                writer, channel, ..
            } => {
                writer
                    .execute(
                        "SELECT public.bus_publish($1, $2, $3::text::jsonb)",
                        &[channel, &queue, &message],
                    )
                    .await?;
            }
        }
        Ok(())
    }

    pub fn needs_discovery_delay(&self) -> bool {
        matches!(self, Self::Direct { .. })
    }

    pub async fn read(&self, queue: &str) -> Result<Vec<Row>, PgmqWorkerError> {
        let max_jsonb_text = (wire::LIMIT * 2) as i32;
        let rows = match self {
            Self::Direct { client, .. } => {
                client.query(
                    "SELECT msg_id, CASE WHEN octet_length(message::text) <= $2 THEN message::text END \
                     FROM pgmq.read($1, 30, 16) ORDER BY msg_id", &[&queue, &max_jsonb_text],
                ).await?
            }
            Self::Isolated { reader, channel, .. } => {
                reader.query(
                    "SELECT msg_id, CASE WHEN octet_length(message::text) <= $3 THEN message::text END \
                     FROM public.bus_subscribe($1, $2, 30, 16, 1) ORDER BY msg_id", &[&queue, channel, &max_jsonb_text],
                ).await?
            }
        };
        Ok(rows)
    }

    pub async fn acknowledge(&self, queue: &str, id: i64) -> Result<(), PgmqWorkerError> {
        match self {
            Self::Direct { client, .. } => {
                client
                    .execute("SELECT pgmq.delete($1, $2::bigint)", &[&queue, &id])
                    .await?;
            }
            Self::Isolated {
                writer, channel, ..
            } => {
                writer
                    .execute(
                        "SELECT public.bus_archive($1, $2, $3)",
                        &[&queue, channel, &id],
                    )
                    .await?;
            }
        }
        Ok(())
    }

    pub async fn leave(&self, queue: &str) -> Result<(), PgmqWorkerError> {
        match self {
            Self::Direct { client, .. } => {
                client
                    .execute("SELECT pgmq.drop_queue($1)", &[&queue])
                    .await?;
            }
            Self::Isolated {
                writer, channel, ..
            } => {
                writer
                    .execute("SELECT public.bus_leave($1, $2)", &[&queue, channel])
                    .await?;
            }
        }
        Ok(())
    }
}
