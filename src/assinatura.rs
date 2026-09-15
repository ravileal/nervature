use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

const PREFIXO: &str = "sha256=";

pub fn assinar(segredo: &[u8], corpo: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(segredo).expect("HMAC aceita qualquer tamanho de chave");
    mac.update(corpo);
    format!("{PREFIXO}{}", hex::encode(mac.finalize().into_bytes()))
}

pub fn verificar_assinatura(segredo: &[u8], corpo: &[u8], cabecalho: &str) -> bool {
    let Some(hex_str) = cabecalho.strip_prefix(PREFIXO) else {
        return false;
    };
    let Ok(esperado) = hex::decode(hex_str) else {
        return false;
    };
    let mut mac = HmacSha256::new_from_slice(segredo).expect("HMAC aceita qualquer tamanho de chave");
    mac.update(corpo);
    mac.verify_slice(&esperado).is_ok()
}

#[cfg(test)]
mod testes {
    use super::*;

    #[test]
    fn assinatura_valida_confere() {
        let segredo = b"segredo-de-teste";
        let corpo = b"{\"titulo\":\"oi\"}";
        let cabecalho = assinar(segredo, corpo);
        assert!(verificar_assinatura(segredo, corpo, &cabecalho));
    }

    #[test]
    fn assinatura_rejeita_corpo_alterado() {
        let cabecalho = assinar(b"k", b"original");
        assert!(!verificar_assinatura(b"k", b"alterado", &cabecalho));
    }

    #[test]
    fn assinatura_rejeita_segredo_errado() {
        let cabecalho = assinar(b"k", b"corpo");
        assert!(!verificar_assinatura(b"outro", b"corpo", &cabecalho));
    }

    #[test]
    fn assinatura_rejeita_formato_invalido() {
        assert!(!verificar_assinatura(b"k", b"corpo", "sem-prefixo"));
        assert!(!verificar_assinatura(b"k", b"corpo", "sha256=zzzz"));
    }
}
