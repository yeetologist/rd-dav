use crate::rar::{ArchiveError, dos_time_to_iso, sanitize_inner_path};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::time::Duration;

const EOCD_SIG: u32 = 0x0605_4b50;
const CDH_SIG: u32 = 0x0201_4b50;
const LFH_SIG: u32 = 0x0403_4b50;
const ZIP64_EOCD_LOC_SIG: u32 = 0x0706_4b50;
const ZIP64_EOCD_SIG: u32 = 0x0606_4b50;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZipEntry {
    pub path: String,
    pub local_header_offset: u64,
    pub data_offset: Option<u64>,
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtime: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ZipParseResult {
    pub supported: bool,
    pub reason: Option<String>,
    pub entries: Vec<ZipEntry>,
}

fn read_u16_le(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

fn read_u32_le(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

fn read_u64_le(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        buf[off],
        buf[off + 1],
        buf[off + 2],
        buf[off + 3],
        buf[off + 4],
        buf[off + 5],
        buf[off + 6],
        buf[off + 7],
    ])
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
        .map_err(|e| ArchiveError::Transient(format!("ZIP range transport error: {e}")))?;
    let status = resp.status();
    if status.as_u16() == 429 || status.is_server_error() {
        return Err(ArchiveError::Transient(format!("ZIP range HTTP {status}")));
    }
    if !status.is_success() && status.as_u16() != 206 {
        return Err(ArchiveError::Transient(format!("ZIP range HTTP {status}")));
    }
    resp.bytes()
        .await
        .map(|b| b.to_vec())
        .map_err(|e| ArchiveError::Transient(format!("ZIP range body error: {e}")))
}

pub fn parse_central_directory(cd: &[u8]) -> ZipParseResult {
    let mut pos = 0usize;
    let mut entries = Vec::new();

    while pos + 46 <= cd.len() {
        if read_u32_le(cd, pos) != CDH_SIG {
            break;
        }
        let flags = read_u16_le(cd, pos + 8);
        let method = read_u16_le(cd, pos + 10);
        let dos_time = read_u16_le(cd, pos + 12) as u32;
        let dos_date = read_u16_le(cd, pos + 14) as u32;
        let comp_size32 = read_u32_le(cd, pos + 20) as u64;
        let unp_size32 = read_u32_le(cd, pos + 24) as u64;
        let name_len = read_u16_le(cd, pos + 28) as usize;
        let extra_len = read_u16_le(cd, pos + 30) as usize;
        let comment_len = read_u16_le(cd, pos + 32) as usize;
        let lfh_off32 = read_u32_le(cd, pos + 42) as u64;

        let name_start = pos + 46;
        let name_end = (name_start + name_len).min(cd.len());
        let extra_start = name_end;
        let extra_end = (extra_start + extra_len).min(cd.len());
        let raw_name = String::from_utf8_lossy(&cd[name_start..name_end]);
        let is_dir = raw_name.ends_with('/');

        let mut unp_size = unp_size32;
        let mut comp_size = comp_size32;
        let mut lfh_off = lfh_off32;

        if unp_size32 == 0xffff_ffff || comp_size32 == 0xffff_ffff || lfh_off32 == 0xffff_ffff {
            let extra = &cd[extra_start..extra_end];
            let mut ep = 0usize;
            while ep + 4 <= extra.len() {
                let tag = read_u16_le(extra, ep);
                let sz = read_u16_le(extra, ep + 2) as usize;
                ep += 4;
                if tag == 0x0001 && ep + sz <= extra.len() {
                    let mut p = ep;
                    if unp_size32 == 0xffff_ffff && p + 8 <= ep + sz {
                        unp_size = read_u64_le(extra, p);
                        p += 8;
                    }
                    if comp_size32 == 0xffff_ffff && p + 8 <= ep + sz {
                        comp_size = read_u64_le(extra, p);
                        p += 8;
                    }
                    if lfh_off32 == 0xffff_ffff && p + 8 <= ep + sz {
                        lfh_off = read_u64_le(extra, p);
                    }
                    break;
                }
                ep += sz;
            }
        }

        pos = (extra_end + comment_len).min(cd.len());

        if is_dir {
            continue;
        }
        if (flags & 0x0001) != 0 || method != 0 || comp_size != unp_size {
            return ZipParseResult {
                supported: false,
                reason: Some(format!(
                    "ZIP entry compressed/encrypted (method={method}, flags=0x{flags:x})"
                )),
                entries: Vec::new(),
            };
        }

        let clean = sanitize_inner_path(&raw_name);
        if !clean.is_empty() {
            entries.push(ZipEntry {
                path: clean,
                local_header_offset: lfh_off,
                data_offset: None,
                size: unp_size,
                mtime: dos_time_to_iso((dos_date << 16) | dos_time),
            });
        }
    }

    ZipParseResult {
        supported: !entries.is_empty(),
        reason: None,
        entries,
    }
}

pub async fn parse_remote_zip(
    client: &Client,
    url: &str,
    total_size: u64,
) -> Result<ZipParseResult, ArchiveError> {
    if total_size < 22 {
        return Ok(ZipParseResult {
            supported: false,
            reason: Some("file too small for ZIP".into()),
            entries: Vec::new(),
        });
    }
    let tail_len = 65557u64.min(total_size);
    let tail_start = total_size - tail_len;
    let tail = fetch_range(client, url, tail_start, tail_len).await?;

    let mut eocd_pos = None;
    if tail.len() >= 22 {
        for i in (0..=tail.len() - 22).rev() {
            if read_u32_le(&tail, i) == EOCD_SIG {
                eocd_pos = Some(i);
                break;
            }
        }
    }
    let Some(ep) = eocd_pos else {
        return Ok(ZipParseResult {
            supported: false,
            reason: Some("ZIP EOCD not found".into()),
            entries: Vec::new(),
        });
    };

    let mut cd_size = read_u32_le(&tail, ep + 12) as u64;
    let mut cd_offset = read_u32_le(&tail, ep + 16) as u64;

    if (cd_size == 0xffff_ffff || cd_offset == 0xffff_ffff) && ep >= 20 {
        let loc_pos = ep - 20;
        if read_u32_le(&tail, loc_pos) == ZIP64_EOCD_LOC_SIG {
            let z64_off = read_u64_le(&tail, loc_pos + 8);
            let z64 = fetch_range(client, url, z64_off, 56).await?;
            if z64.len() >= 56 && read_u32_le(&z64, 0) == ZIP64_EOCD_SIG {
                cd_size = read_u64_le(&z64, 40);
                cd_offset = read_u64_le(&z64, 48);
            }
        }
    }

    if cd_size == 0 || cd_size > 32 * 1024 * 1024 || cd_offset + cd_size > total_size {
        return Ok(ZipParseResult {
            supported: false,
            reason: Some("invalid ZIP central directory bounds".into()),
            entries: Vec::new(),
        });
    }

    let cd = fetch_range(client, url, cd_offset, cd_size).await?;
    Ok(parse_central_directory(&cd))
}

pub async fn resolve_zip_data_offset(
    client: &Client,
    url: &str,
    local_header_offset: u64,
) -> Result<u64, ArchiveError> {
    let hdr = fetch_range(client, url, local_header_offset, 30).await?;
    if hdr.len() < 30 || read_u32_le(&hdr, 0) != LFH_SIG {
        return Err(ArchiveError::Damaged(
            "invalid ZIP local file header".into(),
        ));
    }
    let name_len = read_u16_le(&hdr, 26) as u64;
    let extra_len = read_u16_le(&hdr, 28) as u64;
    Ok(local_header_offset + 30 + name_len + extra_len)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_store_mode_central_directory_entry() {
        let name = b"Folder/video.mp4";
        let mut cd = vec![0u8; 46 + name.len()];
        cd[0..4].copy_from_slice(&CDH_SIG.to_le_bytes());
        cd[10..12].copy_from_slice(&0u16.to_le_bytes());
        cd[20..24].copy_from_slice(&12345u32.to_le_bytes());
        cd[24..28].copy_from_slice(&12345u32.to_le_bytes());
        cd[28..30].copy_from_slice(&(name.len() as u16).to_le_bytes());
        cd[42..46].copy_from_slice(&64u32.to_le_bytes());
        cd[46..].copy_from_slice(name);

        let parsed = parse_central_directory(&cd);
        assert!(parsed.supported);
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.entries[0].path, "Folder/video.mp4");
        assert_eq!(parsed.entries[0].size, 12345);
        assert_eq!(parsed.entries[0].local_header_offset, 64);
    }
}
