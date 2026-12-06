use anyhow::{bail, Context, Result};

/// The pgoutput messages this lab needs. Row-change messages are intentionally ignored:
/// the source transaction emits a domain event with `pg_logical_emit_message`.
#[derive(Debug, PartialEq)]
pub enum Message {
    Begin {
        xid: u32,
    },
    Commit {
        commit_lsn: u64,
        end_lsn: u64,
    },
    Logical {
        transactional: bool,
        message_lsn: u64,
        prefix: String,
        content: Vec<u8>,
    },
    Other,
}

pub fn decode(input: &[u8]) -> Result<Message> {
    let (&tag, body) = input.split_first().context("empty pgoutput message")?;
    let mut cursor = Cursor::new(body);

    match tag {
        b'B' => {
            let _final_lsn = cursor.u64()?;
            let _commit_timestamp = cursor.i64()?;
            let xid = cursor.u32()?;
            cursor.finish()?;
            Ok(Message::Begin { xid })
        }
        b'C' => {
            let _flags = cursor.u8()?;
            let commit_lsn = cursor.u64()?;
            let end_lsn = cursor.u64()?;
            let _commit_timestamp = cursor.i64()?;
            cursor.finish()?;
            Ok(Message::Commit {
                commit_lsn,
                end_lsn,
            })
        }
        b'M' => {
            // Protocol v1 is requested, so there is no streamed-transaction xid field.
            let flags = cursor.u8()?;
            let message_lsn = cursor.u64()?;
            let prefix = cursor.cstring()?;
            let content_len = cursor.u32()? as usize;
            let content = cursor.bytes(content_len)?.to_vec();
            cursor.finish()?;
            Ok(Message::Logical {
                transactional: flags & 1 == 1,
                message_lsn,
                prefix,
                content,
            })
        }
        _ => Ok(Message::Other),
    }
}

pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xffff_ffff)
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.bytes(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.bytes(4)?.try_into()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.bytes(8)?.try_into()?))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.bytes(8)?.try_into()?))
    }

    fn cstring(&mut self) -> Result<String> {
        let remaining = &self.bytes[self.offset..];
        let length = remaining
            .iter()
            .position(|byte| *byte == 0)
            .context("unterminated pgoutput string")?;
        let value = std::str::from_utf8(&remaining[..length])
            .context("pgoutput string is not UTF-8")?
            .to_owned();
        self.offset += length + 1;
        Ok(value)
    }

    fn bytes(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(count)
            .context("pgoutput offset overflow")?;
        if end > self.bytes.len() {
            bail!(
                "truncated pgoutput message: need {count} bytes at offset {}, have {}",
                self.offset,
                self.bytes.len().saturating_sub(self.offset)
            );
        }
        let value = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(value)
    }

    fn finish(&self) -> Result<()> {
        if self.offset != self.bytes.len() {
            bail!(
                "unexpected trailing pgoutput bytes: {}",
                self.bytes.len() - self.offset
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_transactional_logical_message() {
        let payload = br#"{"event_type":"order.created"}"#;
        let mut bytes = vec![b'M', 1];
        bytes.extend_from_slice(&0x0000_0001_0000_002au64.to_be_bytes());
        bytes.extend_from_slice(b"order-events\0");
        bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(payload);

        assert_eq!(
            decode(&bytes).unwrap(),
            Message::Logical {
                transactional: true,
                message_lsn: 0x0000_0001_0000_002a,
                prefix: "order-events".to_owned(),
                content: payload.to_vec(),
            }
        );
    }

    #[test]
    fn decodes_commit_boundary() {
        let mut bytes = vec![b'C', 0];
        bytes.extend_from_slice(&0x16b6c50u64.to_be_bytes());
        bytes.extend_from_slice(&0x16b6c88u64.to_be_bytes());
        bytes.extend_from_slice(&123_i64.to_be_bytes());

        assert_eq!(
            decode(&bytes).unwrap(),
            Message::Commit {
                commit_lsn: 0x16b6c50,
                end_lsn: 0x16b6c88,
            }
        );
        assert_eq!(format_lsn(0x0000_0016_b374_d848), "16/B374D848");
    }

    #[test]
    fn rejects_truncated_message() {
        let error = decode(&[b'M', 1, 0]).unwrap_err().to_string();
        assert!(error.contains("truncated"));
    }
}
