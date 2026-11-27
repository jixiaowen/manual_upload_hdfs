//! Password encryption helpers for values stored in the config file.
//!
//! Format: `enc:v1:<base64(salt[16] || nonce[12] || ciphertext+tag[16])>`
//! Key derivation: PBKDF2-HMAC-SHA256(salt, 600_000) over the passphrase held
//! in the `STREAM_UNPACK_KEY` environment variable. AEAD: AES-256-GCM with a
//! fixed associated-data string so a ciphertext cannot be moved to another
//! purpose. The passphrase itself is **never** written to the config file.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use anyhow::{anyhow, bail, Context, Result};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use pbkdf2::pbkdf2_hmac_array;
use sha2::Sha256;

/// Environment variable holding the base64-encoded master key/passphrase.
pub const KEY_ENV: &str = "STREAM_UNPACK_KEY";

const PREFIX: &str = "enc:v1:";
const PBKDF2_ROUNDS: u32 = 600_000;
const SALT_LEN: usize = 16;
const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
const AAD: &[u8] = b"stream-unpack-hdfs/v1";

/// Generate a new random 256-bit master key (base64, 44 chars).
pub fn generate_key() -> Result<String> {
    let mut bytes = [0u8; 32];
    random_bytes(&mut bytes)?;
    Ok(STANDARD.encode(bytes))
}

/// Encrypt a plaintext secret using the master key from the environment.
pub fn encrypt(plaintext: &str) -> Result<String> {
    let master = read_master_key()?;
    let mut salt = [0u8; SALT_LEN];
    let mut nonce = [0u8; NONCE_LEN];
    random_bytes(&mut salt)?;
    random_bytes(&mut nonce)?;

    let aes_key = pbkdf2_hmac_array::<Sha256, 32>(&master, &salt, PBKDF2_ROUNDS);
    let cipher = Aes256Gcm::new_from_slice(&aes_key)
        .map_err(|_| anyhow!("AES-256-GCM key initialization failed"))?;
    let nonce = Nonce::try_from(&nonce[..])
        .map_err(|_| anyhow!("invalid AES-GCM nonce"))?;
    let ciphertext = cipher
        .encrypt(
            &nonce,
            Payload {
                msg: plaintext.as_bytes(),
                aad: AAD,
            },
        )
        .map_err(|_| anyhow!("AES-256-GCM encryption failed"))?;

    let mut blob = Vec::with_capacity(SALT_LEN + NONCE_LEN + ciphertext.len());
    blob.extend_from_slice(&salt);
    blob.extend_from_slice(&nonce);
    blob.extend_from_slice(&ciphertext);
    Ok(format!("{}{}", PREFIX, STANDARD.encode(blob)))
}

/// Decrypt a config value. Plaintext (no `enc:v1:` prefix) is rejected.
pub fn decrypt_stored(value: &str) -> Result<String> {
    let encoded = value.strip_prefix(PREFIX).ok_or_else(|| {
        anyhow!(
            "明文密码/口令不允许出现在配置文件中；请使用 --encrypt 生成 enc:v1: 开头的密文"
        )
    })?;
    let blob = STANDARD
        .decode(encoded)
        .context("加密值的 base64 编码无效")?;
    if blob.len() < SALT_LEN + NONCE_LEN + TAG_LEN {
        bail!("加密值太短，格式不正确");
    }

    let master = read_master_key()?;
    let salt = &blob[..SALT_LEN];
    let nonce = &blob[SALT_LEN..SALT_LEN + NONCE_LEN];
    let ciphertext = &blob[SALT_LEN + NONCE_LEN..];
    let aes_key = pbkdf2_hmac_array::<Sha256, 32>(&master, salt, PBKDF2_ROUNDS);
    let cipher = Aes256Gcm::new_from_slice(&aes_key)
        .map_err(|_| anyhow!("AES-256-GCM key initialization failed"))?;
    let nonce = Nonce::try_from(nonce).map_err(|_| anyhow!("invalid AES-GCM nonce"))?;
    let plaintext = cipher
        .decrypt(
            &nonce,
            Payload {
                msg: ciphertext,
                aad: AAD,
            },
        )
        .map_err(|_| {
            anyhow!(
                "解密失败：{} 不正确或密文已被篡改",
                KEY_ENV
            )
        })?;
    String::from_utf8(plaintext).context("解密结果是无效的 UTF-8 文本")
}

fn read_master_key() -> Result<Vec<u8>> {
    let value = std::env::var(KEY_ENV).with_context(|| {
        format!(
            "需要环境变量 {} 保存主密钥（用 --gen-key 生成，勿写入配置文件）",
            KEY_ENV
        )
    })?;
    let key = STANDARD
        .decode(value.trim())
        .context("主密钥必须是 base64 编码")?;
    if key.len() < 16 {
        bail!("主密钥太短：解码后至少需要 16 字节");
    }
    Ok(key)
}

fn random_bytes(buf: &mut [u8]) -> Result<()> {
    getrandom::fill(buf).map_err(|e| anyhow!("获取系统随机数失败: {}", e))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_key() {
        // SAFETY: tests are single-threaded per process in this module and the
        // value is fixed; no other test reads the variable concurrently.
        std::env::set_var(KEY_ENV, STANDARD.encode([7u8; 32]));
    }

    #[test]
    fn round_trip_and_tamper_detection() {
        set_key();
        let enc = encrypt("s3cr3t").unwrap();
        assert!(enc.starts_with(PREFIX));
        assert_eq!(decrypt_stored(&enc).unwrap(), "s3cr3t");

        let mut blob = STANDARD.decode(&enc[PREFIX.len()..]).unwrap();
        *blob.last_mut().unwrap() ^= 0x01;
        let tampered = format!("{}{}", PREFIX, STANDARD.encode(blob));
        assert!(decrypt_stored(&tampered).is_err());
    }

    #[test]
    fn plaintext_is_rejected() {
        assert!(decrypt_stored("plain-password").is_err());
    }
}
