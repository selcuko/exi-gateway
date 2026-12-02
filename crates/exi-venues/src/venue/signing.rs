//! ES256 JWT signing. Claims and endpoint binding belong to the API lane.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use p256::ecdsa::{signature::Signer, Signature, SigningKey};
use p256::elliptic_curve::rand_core::{OsRng, RngCore};
use p256::pkcs8::DecodePrivateKey;
use serde::Serialize;
use thiserror::Error;

use crate::SecretValue;

#[derive(Debug, Error)]
pub enum JwtSigningError {
    #[error("ES256 requires a valid P-256 SEC1 or PKCS8 PEM private key")]
    InvalidPrivateKey,
    #[error("JWT header or claims cannot be encoded")]
    InvalidClaims,
    #[error("JWT nonce entropy is unavailable")]
    Entropy,
}

#[derive(Clone)]
pub struct Es256Key(SigningKey);

impl Es256Key {
    pub fn from_pem(pem: &str) -> Result<Self, JwtSigningError> {
        let secret = p256::SecretKey::from_pkcs8_pem(pem)
            .or_else(|_| p256::SecretKey::from_sec1_pem(pem))
            .map_err(|_| JwtSigningError::InvalidPrivateKey)?;
        Ok(Self(SigningKey::from(secret)))
    }

    pub fn sign_jwt(
        &self,
        header: &impl Serialize,
        claims: &impl Serialize,
    ) -> Result<SecretValue, JwtSigningError> {
        let header = serde_json::to_vec(header).map_err(|_| JwtSigningError::InvalidClaims)?;
        let claims = serde_json::to_vec(claims).map_err(|_| JwtSigningError::InvalidClaims)?;
        let preimage = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header),
            URL_SAFE_NO_PAD.encode(claims)
        );
        let signature: Signature = self.0.sign(preimage.as_bytes());
        Ok(SecretValue::new(format!(
            "{preimage}.{}",
            URL_SAFE_NO_PAD.encode(signature.to_bytes())
        )))
    }
}

pub fn jwt_nonce() -> Result<String, JwtSigningError> {
    let mut bytes = [0_u8; 16];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| JwtSigningError::Entropy)?;
    let mut nonce = String::with_capacity(32);
    for byte in bytes {
        use std::fmt::Write;
        write!(&mut nonce, "{byte:02x}").map_err(|_| JwtSigningError::Entropy)?;
    }
    Ok(nonce)
}
