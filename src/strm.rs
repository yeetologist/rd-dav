use crate::cache::atomic_write;
use anyhow::Result;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

pub struct StrmSigner {
    secret: Vec<u8>,
}

impl StrmSigner {
    pub fn load_or_create(cache_dir: &Path) -> Result<Self> {
        let secret_path = cache_dir.join("strm_secret");
        if let Ok(raw) = fs::read(&secret_path)
            && raw.len() >= 32
        {
            return Ok(Self { secret: raw });
        }
        let mut hasher = Sha256::new();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        hasher.update(now.to_le_bytes());
        hasher.update(std::process::id().to_le_bytes());
        hasher.update(cache_dir.to_string_lossy().as_bytes());
        let secret = hasher.finalize().to_vec();
        let _ = atomic_write(&secret_path, &secret);
        Ok(Self { secret })
    }

    pub fn sign(&self, rel_path: &str) -> String {
        let mut mac =
            HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts any key length");
        mac.update(rel_path.as_bytes());
        let bytes = mac.finalize().into_bytes();
        let mut hex = String::with_capacity(32);
        for b in &bytes[..16] {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{b:02x}");
        }
        hex
    }

    pub fn verify(&self, rel_path: &str, sig: &str) -> bool {
        let expected = self.sign(rel_path);
        expected.len() == sig.len()
            && expected
                .bytes()
                .zip(sig.bytes())
                .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strm_hmac_sign_and_verify() {
        let signer = StrmSigner {
            secret: b"0123456789abcdef0123456789abcdef".to_vec(),
        };
        let sig = signer.sign("torrents/Test/movie.mkv");
        assert_eq!(sig.len(), 32);
        assert!(signer.verify("torrents/Test/movie.mkv", &sig));
        assert!(!signer.verify("torrents/Test/other.mkv", &sig));
        assert!(!signer.verify(
            "torrents/Test/movie.mkv",
            "00000000000000000000000000000000"
        ));
    }
}
