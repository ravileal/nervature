use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

const PREFIXO: &str = "sha256=";

pub fn sign(secret: &[u8], body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC aceita qualquer tamanho de key");
    mac.update(body);
    format!("{PREFIXO}{}", hex::encode(mac.finalize().into_bytes()))
}

pub fn verify_signature(secret: &[u8], body: &[u8], header: &str) -> bool {
    let Some(hex_str) = header.strip_prefix(PREFIXO) else {
        return false;
    };
    let Ok(expected) = hex::decode(hex_str) else {
        return false;
    };
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC aceita qualquer tamanho de key");
    mac.update(body);
    mac.verify_slice(&expected).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_valida_confere() {
        let secret = b"secret-de-test";
        let body = b"{\"title\":\"oi\"}";
        let header = sign(secret, body);
        assert!(verify_signature(secret, body, &header));
    }

    #[test]
    fn signature_rejeita_body_alterado() {
        let header = sign(b"k", b"original");
        assert!(!verify_signature(b"k", b"alterado", &header));
    }

    #[test]
    fn signature_rejeita_secret_errado() {
        let header = sign(b"k", b"body");
        assert!(!verify_signature(b"outro", b"body", &header));
    }

    #[test]
    fn signature_rejeita_formato_invalid() {
        assert!(!verify_signature(b"k", b"body", "sem-prefix"));
        assert!(!verify_signature(b"k", b"body", "sha256=zzzz"));
    }
}
