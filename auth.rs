/// Authentication module
///
/// Handles two levels of Polymarket CLOB authentication:
///  - Level 1: EIP-712 signature with the private key (used to derive API credentials)
///  - Level 2: HMAC-SHA256 per-request signature (used for trading endpoints)
///
/// Also handles EIP-712 signing of Order structs for on-chain settlement.

use anyhow::{Context, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use base64::{engine::general_purpose::{STANDARD, URL_SAFE}, Engine};
use alloy::primitives::{keccak256, U256, B256};
use alloy::signers::local::PrivateKeySigner;
use alloy::signers::SignerSync;
use chrono::Utc;
use std::str::FromStr;
use hex;

use crate::types::{ApiCredentials, OrderFields};

// ─── Contract / Domain Constants ──────────────────────────────────────────

pub const EXCHANGE_ADDRESS: &str = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E";
pub const CHAIN_ID_POLYGON: u64 = 137;
pub const CHAIN_ID_AMOY: u64 = 80002;

// Keccak256("Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)")
const ORDER_TYPE_STR: &str = "Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)";

// Keccak256("ClobAuth(address address,string timestamp,uint256 nonce,string message)")
const CLOB_AUTH_TYPE_STR: &str = "ClobAuth(address address,string timestamp,uint256 nonce,string message)";

// EIP-712 domain type hash:
// keccak256("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)")
const DOMAIN_TYPE_STR: &str = "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";

// Domain without verifyingContract (for ClobAuth):
// keccak256("EIP712Domain(string name,string version,uint256 chainId)")
const CLOB_DOMAIN_TYPE_STR: &str = "EIP712Domain(string name,string version,uint256 chainId)";

// ─── EIP-712 Helpers ───────────────────────────────────────────────────────

fn keccak256_str(s: &str) -> B256 {
    keccak256(s.as_bytes())
}

/// ABI-encode a sequence of 32-byte words and hash them.
/// Each element must be already padded to exactly 32 bytes.
fn abi_encode_packed_32(words: &[B256]) -> B256 {
    let mut buf = Vec::with_capacity(words.len() * 32);
    for w in words {
        buf.extend_from_slice(w.as_slice());
    }
    keccak256(&buf)
}

fn address_to_word(addr: &str) -> Result<B256> {
    let addr = addr.trim_start_matches("0x");
    let bytes = hex::decode(addr).context("invalid address hex")?;
    anyhow::ensure!(bytes.len() == 20, "address must be 20 bytes");
    let mut word = [0u8; 32];
    word[12..].copy_from_slice(&bytes);
    Ok(B256::from(word))
}

fn u256_to_word(v: U256) -> B256 {
    B256::from(v.to_be_bytes::<32>())
}

fn u64_to_word(v: u64) -> B256 {
    u256_to_word(U256::from(v))
}

fn u32_to_word(v: u32) -> B256 {
    u256_to_word(U256::from(v))
}

fn u8_to_word(v: u8) -> B256 {
    u256_to_word(U256::from(v))
}

// ─── Domain Separators ────────────────────────────────────────────────────

/// Compute the EIP-712 domain separator for the CTF Exchange contract.
pub fn exchange_domain_separator(chain_id: u64) -> B256 {
    let domain_type_hash = keccak256_str(DOMAIN_TYPE_STR);
    let name_hash = keccak256_str("Polymarket CTF Exchange");
    let version_hash = keccak256_str("1");
    let chain_id_word = u64_to_word(chain_id);
    let contract_word = address_to_word(EXCHANGE_ADDRESS).expect("valid exchange address");

    abi_encode_packed_32(&[
        domain_type_hash,
        name_hash,
        version_hash,
        chain_id_word,
        contract_word,
    ])
}

/// Compute the EIP-712 domain separator for ClobAuth (no verifyingContract).
pub fn clob_auth_domain_separator(chain_id: u64) -> B256 {
    let domain_type_hash = keccak256_str(CLOB_DOMAIN_TYPE_STR);
    let name_hash = keccak256_str("ClobAuthDomain");
    let version_hash = keccak256_str("1");
    let chain_id_word = u64_to_word(chain_id);

    abi_encode_packed_32(&[
        domain_type_hash,
        name_hash,
        version_hash,
        chain_id_word,
    ])
}

// ─── Order EIP-712 Signing ────────────────────────────────────────────────

pub fn hash_order(fields: &OrderFields) -> Result<B256> {
    let type_hash = keccak256_str(ORDER_TYPE_STR);
    let token_id = U256::from_str(&fields.token_id).context("invalid token_id")?;

    let struct_hash = abi_encode_packed_32(&[
        type_hash,
        u64_to_word(fields.salt),
        address_to_word(&fields.maker)?,
        address_to_word(&fields.signer)?,
        address_to_word(&fields.taker)?,
        u256_to_word(token_id),
        u64_to_word(fields.maker_amount),
        u64_to_word(fields.taker_amount),
        u64_to_word(fields.expiration),
        u64_to_word(fields.nonce),
        u32_to_word(fields.fee_rate_bps),
        u8_to_word(fields.side.as_u8()),
        u8_to_word(fields.signature_type as u8),
    ]);

    let domain_sep = exchange_domain_separator(CHAIN_ID_POLYGON);

    // Final hash: keccak256("\x19\x01" + domainSeparator + structHash)
    let mut preimage = Vec::with_capacity(2 + 32 + 32);
    preimage.extend_from_slice(&[0x19, 0x01]);
    preimage.extend_from_slice(domain_sep.as_slice());
    preimage.extend_from_slice(struct_hash.as_slice());

    Ok(keccak256(&preimage))
}

/// Normalize a signature's v byte to Ethereum convention (27 or 28).
/// alloy's `as_bytes()` returns v=0 or v=1; Polymarket's ecrecover expects 27/28.
fn normalize_sig(sig: alloy::primitives::PrimitiveSignature) -> [u8; 65] {
    let mut bytes = sig.as_bytes();
    if bytes[64] < 27 {
        bytes[64] += 27;
    }
    bytes
}

/// Sign an order with the private key and return the hex signature.
pub fn sign_order(fields: &OrderFields, signer: &PrivateKeySigner) -> Result<String> {
    let hash = hash_order(fields)?;
    let sig = signer.sign_hash_sync(&hash)?;
    Ok(format!("0x{}", hex::encode(normalize_sig(sig))))
}

// ─── ClobAuth EIP-712 Signing ─────────────────────────────────────────────

/// Sign the ClobAuth message for Level 1 authentication.
/// Returns (address, timestamp, signature) as header values.
pub fn sign_clob_auth(
    signer: &PrivateKeySigner,
    chain_id: u64,
    nonce: u64,
) -> Result<(String, String, String)> {
    let address = signer.address().to_checksum(None);
    let timestamp = Utc::now().timestamp().to_string();

    let type_hash = keccak256_str(CLOB_AUTH_TYPE_STR);
    let address_word = address_to_word(&address)?;
    let timestamp_hash = keccak256_str(&timestamp);
    let nonce_word = u64_to_word(nonce);
    let message_hash =
        keccak256_str("This message attests that I control the given wallet");

    let struct_hash = abi_encode_packed_32(&[
        type_hash,
        address_word,
        timestamp_hash,
        nonce_word,
        message_hash,
    ]);

    let domain_sep = clob_auth_domain_separator(chain_id);

    let mut preimage = Vec::with_capacity(2 + 32 + 32);
    preimage.extend_from_slice(&[0x19, 0x01]);
    preimage.extend_from_slice(domain_sep.as_slice());
    preimage.extend_from_slice(struct_hash.as_slice());

    let hash = keccak256(&preimage);
    let sig = signer.sign_hash_sync(&hash)?;
    let sig_hex = format!("0x{}", hex::encode(normalize_sig(sig)));

    Ok((address, timestamp, sig_hex))
}

// ─── Level 2 HMAC-SHA256 Signing ──────────────────────────────────────────

type HmacSha256 = Hmac<Sha256>;

/// Compute HMAC-SHA256 signature for Level 2 API requests.
/// message = timestamp + method.to_uppercase() + request_path + body
pub fn hmac_signature(
    secret: &str,
    timestamp: &str,
    method: &str,
    path: &str,
    body: &str,
) -> Result<String> {
    // Replicar exatamente o que py-clob-client faz:
    //   base64.b64decode(secret.replace("-", "+").replace("_", "/"))
    // Converte base64url → base64 padrão, depois adiciona padding se necessário.
    let std_b64 = secret.replace('-', "+").replace('_', "/");
    let pad = (4 - std_b64.len() % 4) % 4;
    let padded = format!("{}{}", std_b64, "=".repeat(pad));
    let secret_bytes = STANDARD.decode(&padded).context("base64 decode api secret")?;
    let message = format!("{}{}{}{}", timestamp, method.to_uppercase(), path, body);

    let mut mac = HmacSha256::new_from_slice(&secret_bytes)
        .context("invalid HMAC key length")?;
    mac.update(message.as_bytes());
    let result = mac.finalize();
    // Python usa urlsafe_b64encode → saída deve ser URL-safe (- e _)
    Ok(URL_SAFE.encode(result.into_bytes()))
}

/// Build the standard L2 auth headers for a request.
pub fn l2_headers(
    creds: &ApiCredentials,
    method: &str,
    path: &str,
    body: &str,
) -> Result<Vec<(String, String)>> {
    let timestamp = Utc::now().timestamp().to_string();
    let sig = hmac_signature(&creds.api_secret, &timestamp, method, path, body)?;

    Ok(vec![
        ("POLY_ADDRESS".to_string(), creds.address.clone()),
        ("POLY_SIGNATURE".to_string(), sig),
        ("POLY_TIMESTAMP".to_string(), timestamp),
        ("POLY_API_KEY".to_string(), creds.api_key.clone()),
        ("POLY_PASSPHRASE".to_string(), creds.api_passphrase.clone()),
    ])
}

// ─── Tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_address_to_word() {
        let word = address_to_word("0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E").unwrap();
        assert_eq!(&word[0..12], &[0u8; 12]);
        assert_eq!(word[12], 0x4b);
    }

    #[test]
    fn test_domain_separator_not_zero() {
        let sep = exchange_domain_separator(CHAIN_ID_POLYGON);
        assert_ne!(sep, B256::ZERO);
    }

    /// Compare our EIP-712 hashes against Python py_order_utils output.
    /// Python reference values (from debug_order.py with known test data):
    ///   domain_sep:  1a573e3617c78403b5b4b892827992f027b03d4eaf570048b8ee8cdd84d151be
    ///   struct_hash: 721a7639c7a4957d3fa21381a6ce2238c26278d62170b385f4cf145a80866edb
    ///   final_hash:  8225cf27a463c0a4ad6913951bb4e02dc31ed4f5f561ef83bd46f5fd9f0a13f0
    #[test]
    fn test_eip712_matches_python() {
        use crate::types::{OrderFields, Side, SignatureType};

        let fields = OrderFields {
            salt: 12345678,
            maker: "0x90ad246178d9f6584200c20739d81e95b538a2b2".to_string(),
            signer: "0xaF207012fc0ddDC6e21f880Fbe0a66AB1fe592a5".to_string(),
            taker: "0x0000000000000000000000000000000000000000".to_string(),
            token_id: "38318801337966125369637226170036627239648321417869246404889991476853775338014".to_string(),
            maker_amount: 2000000,
            taker_amount: 2352900,
            expiration: 0,
            nonce: 0,
            fee_rate_bps: 0,
            side: Side::Buy,
            signature_type: SignatureType::PolyProxy,
        };

        // Check domain separator
        let domain_sep = exchange_domain_separator(CHAIN_ID_POLYGON);
        let expected_domain = "1a573e3617c78403b5b4b892827992f027b03d4eaf570048b8ee8cdd84d151be";
        assert_eq!(
            hex::encode(domain_sep),
            expected_domain,
            "domain separator mismatch"
        );

        // Check full order hash
        let hash = hash_order(&fields).unwrap();
        let expected_hash = "8225cf27a463c0a4ad6913951bb4e02dc31ed4f5f561ef83bd46f5fd9f0a13f0";
        assert_eq!(
            hex::encode(hash),
            expected_hash,
            "final hash mismatch"
        );

        // Check signature matches Python's
        let signer: PrivateKeySigner = "0xb97d2a0d19bcc10202b4445e1880430976c47d0fdb41841882ed52566b7d4db8"
            .parse().unwrap();
        let sig = sign_order(&fields, &signer).unwrap();
        let expected_sig = "0x06a673db473481ccb67bd69f3141e937a685b62e88a366f57a54ac12dadc47e442ef4d8e28caefd7f9ef5d2cfdce556025519dfc0e78c7862b9e1c3dd5a4997f1c";
        assert_eq!(sig, expected_sig, "signature mismatch");
    }
}
