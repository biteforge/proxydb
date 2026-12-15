// Sealing an external database's connection URL for the registry
// (lean-runtime L7): AES-256-GCM under PROXYDB_SECRET_KEY, a random 96-bit
// nonce per seal, stored as nonce || ciphertext. The registry row never
// holds the password in clear, and neither does any log line.

use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Key, Nonce};

use crate::ERR_VALIDATION;

pub const SECRET_KEY_ENV: &str = "PROXYDB_SECRET_KEY";

pub(crate) struct Sealer(Aes256Gcm);

impl Sealer {
    /// From 64 hex characters (32 bytes): `openssl rand -hex 32`.
    pub(crate) fn from_hex(hex: &str) -> Result<Sealer, String> {
        let hex = hex.trim();
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("{ERR_VALIDATION}{SECRET_KEY_ENV} must be 64 hex characters (openssl rand -hex 32)"));
        }
        let bytes: Vec<u8> = (0..32).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap()).collect();
        Ok(Sealer(Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&bytes))))
    }

    pub(crate) fn from_env() -> Option<Result<Sealer, String>> {
        std::env::var(SECRET_KEY_ENV).ok().filter(|v| !v.trim().is_empty()).map(|v| Sealer::from_hex(&v))
    }

    pub(crate) fn seal(&self, plain: &str) -> Vec<u8> {
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let mut out = nonce.to_vec();
        out.extend(self.0.encrypt(&nonce, plain.as_bytes()).expect("AES-GCM sealing does not fail"));
        out
    }

    pub(crate) fn open(&self, sealed: &[u8]) -> Result<String, String> {
        if sealed.len() < 12 {
            return Err("sealed secret too short".into());
        }
        let (nonce, ct) = sealed.split_at(12);
        let plain = self
            .0
            .decrypt(Nonce::from_slice(nonce), ct)
            .map_err(|_| "sealed with another PROXYDB_SECRET_KEY, or altered".to_string())?;
        String::from_utf8(plain).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::Sealer;

    #[test]
    fn a_sealed_url_opens_only_with_its_key() {
        let a = Sealer::from_hex(&"ab".repeat(32)).unwrap();
        let b = Sealer::from_hex(&"cd".repeat(32)).unwrap();
        let url = "postgres://them:s3cret@db.example.com/works";
        let sealed = a.seal(url);
        assert!(!String::from_utf8_lossy(&sealed).contains("s3cret"));
        assert_ne!(sealed, a.seal(url), "a fresh nonce each time");
        assert_eq!(a.open(&sealed).unwrap(), url);
        assert!(b.open(&sealed).is_err());
        let mut altered = sealed.clone();
        *altered.last_mut().unwrap() ^= 1;
        assert!(a.open(&altered).is_err());
        assert!(Sealer::from_hex("short").is_err());
    }
}
