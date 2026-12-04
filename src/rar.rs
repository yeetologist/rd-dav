use chrono::{TimeZone, Utc};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::Duration;

const RAR4_SIG: &[u8] = &[0x52, 0x61, 0x72, 0x21, 0x1a, 0x07, 0x00];
const RAR5_SIG: &[u8] = &[0x52, 0x61, 0x72, 0x21, 0x1a, 0x07, 0x01, 0x00];

#[derive(Debug, Clone)]
pub enum ArchiveError {
    Transient(String),
    Damaged(String),
}

impl fmt::Display for ArchiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ArchiveError::Transient(s) => write!(f, "transient archive error: {s}"),
            ArchiveError::Damaged(s) => write!(f, "damaged archive: {s}"),
        }
    }
}

impl std::error::Error for ArchiveError {}

impl ArchiveError {
    pub fn is_transient(&self) -> bool {
        matches!(self, ArchiveError::Transient(_))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RarEntry {
    pub path: String,
    pub offset: u64,
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtime: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RarParseResult {
    pub supported: bool,
    pub reason: Option<String>,
    pub entries: Vec<RarEntry>,
}

pub fn decode_rar4_unicode_name(std_name: &[u8], enc_data: &[u8]) -> String {
    if enc_data.is_empty() {
        return String::from_utf8_lossy(std_name).into_owned();
    }
    let high_byte = enc_data[0] as u16;
    let mut enc_pos = 1usize;
    let mut flag_bits = 0u8;
    let mut flags = 0u8;
    let mut name_pos = 0usize;
    let mut out: Vec<u16> = Vec::with_capacity(std_name.len());

    while enc_pos < enc_data.len() {
        if flag_bits == 0 {
            flags = enc_data[enc_pos];
            enc_pos += 1;
            flag_bits = 8;
        }
        let mode = (flags >> 6) & 0x03;
        flags <<= 2;
        flag_bits -= 2;

        match mode {
            0 => {
                if enc_pos >= enc_data.len() {
                    break;
                }
                out.push(enc_data[enc_pos] as u16);
                enc_pos += 1;
            }
            1 => {
                if enc_pos >= enc_data.len() {
                    break;
                }
                out.push((enc_data[enc_pos] as u16) + (high_byte << 8));
                enc_pos += 1;
            }
            2 => {
                if enc_pos + 1 >= enc_data.len() {
                    break;
                }
                let lo = enc_data[enc_pos] as u16;
                let hi = enc_data[enc_pos + 1] as u16;
                enc_pos += 2;
                out.push((hi << 8) | lo);
            }
            _ => {
                if enc_pos >= enc_data.len() {
                    break;
                }
                let len_byte = enc_data[enc_pos];
                enc_pos += 1;
                if (len_byte & 0x80) != 0 {
                    if enc_pos >= enc_data.len() {
                        break;
                    }
                    let corr = enc_data[enc_pos];
                    enc_pos += 1;
                    let count = ((len_byte & 0x7f) as usize) + 2;
                    for _ in 0..count {
                        if name_pos >= std_name.len() {
                            break;
                        }
                        let ch = std_name[name_pos].wrapping_add(corr) as u16;
                        name_pos += 1;
                        out.push(ch + (high_byte << 8));
                    }
                } else {
                    let count = (len_byte as usize) + 2;
                    for _ in 0..count {
                        if name_pos >= std_name.len() {
                            break;
                        }
                        out.push(std_name[name_pos] as u16);
                        name_pos += 1;
                    }
                }
            }
        }
    }

    if out.is_empty() {
        String::from_utf8_lossy(std_name).into_owned()
    } else {
        String::from_utf16_lossy(&out)
    }
}

pub fn sanitize_inner_path(raw: &str) -> String {
    let before_nul = raw.split('\0').next().unwrap_or(raw);
    before_nul
        .replace('\\', "/")
        .split('/')
        .map(str::trim)
        .filter(|seg| !seg.is_empty() && *seg != "." && *seg != "..")
        .collect::<Vec<_>>()
        .join("/")
}

pub fn dos_time_to_iso(dos: u32) -> Option<String> {
    let sec = (dos & 0x1f) * 2;
    let min = (dos >> 5) & 0x3f;
    let hour = (dos >> 11) & 0x1f;
    let day = (dos >> 16) & 0x1f;
    let month = (dos >> 21) & 0x0f;
    let year = ((dos >> 25) & 0x7f) as i32 + 1980;
    Utc.with_ymd_and_hms(year, month, day, hour, min, sec)
        .single()
        .map(|d| d.to_rfc3339())
}

fn read_u16_le(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

fn read_u32_le(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

fn read_vint(buf: &[u8], mut pos: usize) -> Option<(u64, usize)> {
    let mut result = 0u64;
    let mut shift = 0u32;
    while pos < buf.len() {
        let b = buf[pos];
        pos += 1;
        result |= ((b & 0x7f) as u64) << shift;
        if (b & 0x80) == 0 {
            return Some((result, pos));
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
    None
}

async fn fetch_range(
    client: &Client,
    url: &str,
    start: u64,
    len: u64,
) -> Result<Vec<u8>, ArchiveError> {
    let end = start + len.saturating_sub(1);
    let resp = client
        .get(url)
        .header("Range", format!("bytes={start}-{end}"))
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .map_err(|e| ArchiveError::Transient(format!("RAR range transport error: {e}")))?;
    let status = resp.status();
    if status.as_u16() == 429
        || status.is_server_error()
        || (!status.is_success() && status.as_u16() != 206)
    {
        return Err(ArchiveError::Transient(format!("RAR range HTTP {status}")));
    }
    resp.bytes()
        .await
        .map(|b| b.to_vec())
        .map_err(|e| ArchiveError::Transient(format!("RAR range body error: {e}")))
}

async fn parse_rar4(
    client: &Client,
    url: &str,
    total_size: u64,
) -> Result<RarParseResult, ArchiveError> {
    let mut entries = Vec::new();
    let mut offset = RAR4_SIG.len() as u64;

    while offset + 7 <= total_size {
        let fetch_len = 2048u64.min(total_size - offset);
        let mut buf = fetch_range(client, url, offset, fetch_len).await?;
        if buf.len() < 7 {
            break;
        }

        let head_type = buf[2];
        let head_flags = read_u16_le(&buf, 3);
        let head_size = read_u16_le(&buf, 5) as usize;
        if head_size < 7 {
            break;
        }

        if head_size > buf.len() && offset + (head_size as u64) <= total_size {
            buf = fetch_range(client, url, offset, head_size as u64).await?;
        }

        if head_type == 0x7b {
            break;
        }

        if head_type == 0x73 {
            if (head_flags & 0x0080) != 0 {
                return Ok(RarParseResult {
                    supported: false,
                    reason: Some("encrypted RAR4 headers".into()),
                    entries: Vec::new(),
                });
            }
            offset += head_size as u64;
            continue;
        }

        if head_type == 0x74 {
            if buf.len() < 32 {
                break;
            }
            let pack_low = read_u32_le(&buf, 7) as u64;
            let unp_low = read_u32_le(&buf, 11) as u64;
            let ftime = read_u32_le(&buf, 20);
            let method = buf[25];
            let name_size = read_u16_le(&buf, 26) as usize;
            let is_large = (head_flags & 0x0100) != 0;
            let is_dir = (head_flags & 0x00e0) == 0x00e0;
            let is_encrypted = (head_flags & 0x0004) != 0;
            let is_split = (head_flags & 0x0003) != 0;

            let (pack_size, unp_size, name_start) = if is_large && buf.len() >= 40 {
                let pack_high = read_u32_le(&buf, 32) as u64;
                let unp_high = read_u32_le(&buf, 36) as u64;
                (
                    pack_low | (pack_high << 32),
                    unp_low | (unp_high << 32),
                    40usize,
                )
            } else {
                (pack_low, unp_low, 32usize)
            };

            let data_offset = offset + (head_size as u64);
            if !is_dir {
                if is_encrypted || is_split || method != 0x30 {
                    return Ok(RarParseResult {
                        supported: false,
                        reason: Some(format!(
                            "RAR4 entry not streamable (method=0x{method:x}, encrypted={is_encrypted}, split={is_split})"
                        )),
                        entries: Vec::new(),
                    });
                }
                let end = (name_start + name_size).min(buf.len());
                let raw_name = &buf[name_start..end];
                let decoded = if (head_flags & 0x0200) != 0 {
                    if let Some(nul_idx) = raw_name.iter().position(|&b| b == 0) {
                        decode_rar4_unicode_name(&raw_name[..nul_idx], &raw_name[nul_idx + 1..])
                    } else {
                        String::from_utf8_lossy(raw_name).into_owned()
                    }
                } else {
                    String::from_utf8_lossy(raw_name).into_owned()
                };
                let clean = sanitize_inner_path(&decoded);
                if !clean.is_empty() {
                    entries.push(RarEntry {
                        path: clean,
                        offset: data_offset,
                        size: unp_size,
                        mtime: dos_time_to_iso(ftime),
                    });
                }
            }
            offset = data_offset + pack_size;
            continue;
        }

        let add_size = if (head_flags & 0x8000) != 0 && buf.len() >= 11 {
            read_u32_le(&buf, 7) as u64
        } else {
            0
        };
        offset += (head_size as u64) + add_size;
    }

    Ok(RarParseResult {
        supported: !entries.is_empty(),
        reason: None,
        entries,
    })
}

async fn parse_rar5(
    client: &Client,
    url: &str,
    total_size: u64,
) -> Result<RarParseResult, ArchiveError> {
    let mut entries = Vec::new();
    let mut offset = RAR5_SIG.len() as u64;

    while offset + 8 <= total_size {
        let fetch_len = 2048u64.min(total_size - offset);
        let mut buf = fetch_range(client, url, offset, fetch_len).await?;
        if buf.len() < 8 {
            break;
        }

        let Some((body_size, body_start)) = read_vint(&buf, 4) else {
            break;
        };
        let header_total = body_start + (body_size as usize);
        if header_total > buf.len() && offset + (header_total as u64) <= total_size {
            buf = fetch_range(client, url, offset, header_total as u64).await?;
        }

        let mut pos = body_start;
        let Some((head_type, next)) = read_vint(&buf, pos) else {
            break;
        };
        pos = next;
        let Some((head_flags, next)) = read_vint(&buf, pos) else {
            break;
        };
        pos = next;

        if (head_flags & 0x0001) != 0 {
            let Some((_, next)) = read_vint(&buf, pos) else {
                break;
            };
            pos = next;
        }
        let mut data_size = 0u64;
        if (head_flags & 0x0002) != 0 {
            let Some((ds, next)) = read_vint(&buf, pos) else {
                break;
            };
            data_size = ds;
            pos = next;
        }

        if head_type == 5 {
            break;
        }
        if head_type == 4 {
            return Ok(RarParseResult {
                supported: false,
                reason: Some("encrypted RAR5 headers".into()),
                entries: Vec::new(),
            });
        }

        if head_type == 2 {
            let Some((file_flags, next)) = read_vint(&buf, pos) else {
                break;
            };
            pos = next;
            let Some((unp_size, next)) = read_vint(&buf, pos) else {
                break;
            };
            pos = next;
            let Some((_, next)) = read_vint(&buf, pos) else {
                break;
            };
            pos = next;

            let is_dir = (file_flags & 0x0001) != 0;
            let mut mtime = None;
            if (file_flags & 0x0002) != 0 {
                if pos + 4 > buf.len() {
                    break;
                }
                let ux = read_u32_le(&buf, pos) as i64;
                mtime = Utc.timestamp_opt(ux, 0).single().map(|d| d.to_rfc3339());
                pos += 4;
            }
            if (file_flags & 0x0004) != 0 {
                pos += 4;
            }
            let Some((comp, next)) = read_vint(&buf, pos) else {
                break;
            };
            pos = next;
            let method = (comp >> 7) & 0x07;
            let Some((_, next)) = read_vint(&buf, pos) else {
                break;
            };
            pos = next;
            let Some((name_len, next)) = read_vint(&buf, pos) else {
                break;
            };
            pos = next;
            let end = (pos + name_len as usize).min(buf.len());
            let raw_name = &buf[pos..end];

            if !is_dir {
                if method != 0 || (head_flags & 0x0018) != 0 {
                    return Ok(RarParseResult {
                        supported: false,
                        reason: Some(format!("RAR5 entry compressed/split (method={method})")),
                        entries: Vec::new(),
                    });
                }
                let clean = sanitize_inner_path(&String::from_utf8_lossy(raw_name));
                if !clean.is_empty() {
                    entries.push(RarEntry {
                        path: clean,
                        offset: offset + (header_total as u64),
                        size: unp_size,
                        mtime,
                    });
                }
            }
        }

        offset += (header_total as u64) + data_size;
    }

    Ok(RarParseResult {
        supported: !entries.is_empty(),
        reason: None,
        entries,
    })
}

pub async fn parse_remote_rar(
    client: &Client,
    url: &str,
    total_size: u64,
) -> Result<RarParseResult, ArchiveError> {
    if total_size < 16 {
        return Ok(RarParseResult {
            supported: false,
            reason: Some("file too small".into()),
            entries: Vec::new(),
        });
    }
    let head = fetch_range(client, url, 0, 16.min(total_size)).await?;
    if head.starts_with(RAR5_SIG) {
        parse_rar5(client, url, total_size).await
    } else if head.starts_with(RAR4_SIG) {
        parse_rar4(client, url, total_size).await
    } else {
        Ok(RarParseResult {
            supported: false,
            reason: Some("not a RAR4/RAR5 archive".into()),
            entries: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_rar4_unicode_curly_apostrophe() {
        let std_name = b"I'm.mp4";
        let enc_data = [0x20u8, 0b00_01_00_11, b'I', 0x19, b'm', 2];
        let mut std2 = Vec::from(&b"I'm.mp4"[..]);
        std2[0] = b'.';
        std2[1] = b'm';
        std2[2] = b'p';
        std2[3] = b'4';
        let decoded = decode_rar4_unicode_name(&std2, &enc_data);
        assert_eq!(decoded, "I\u{2019}m.mp4");
        assert!(!std_name.is_empty());
    }
}
