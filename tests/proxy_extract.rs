//! E13 etapa 3 — testes do EXTRATOR.
//!
//! O caso central e' o que a medicao revelou: no JSON do Sonarr o `tvdbId` esta' no **offset
//! 4134**, e o teto de 4096 corta ANTES dele. Estes testes fixam a regra que resolve isso:
//! **extrair do corpo completo, depois truncar**.
use webhook_bus::extract::{extrair, CampoExtrair};
use webhook_bus::proxy::{ProxyConfig, RegraExtracao};

fn campos() -> Vec<CampoExtrair> {
    vec![
        CampoExtrair { nome: "tvdb".into(), de: "[].tvdbId".into() },
        CampoExtrair { nome: "tmdb".into(), de: "[].tmdbId".into() },
        CampoExtrair { nome: "title".into(), de: "[].title".into() },
    ]
}

#[test]
fn extrai_de_lista_de_objetos() {
    let corpo = r#"[{"tvdbId":371310,"tmdbId":94664,"title":"Mushoku"},{"tvdbId":999,"tmdbId":1,"title":"Outro"}]"#;
    let r = extrair(corpo, &campos());
    assert_eq!(r.itens_lidos, 6, "3 campos x 2 itens");
    assert!(r.valores.contains(&("tvdb".into(), "371310".into())));
    assert!(r.valores.contains(&("tmdb".into(), "94664".into())));
    assert!(r.valores.contains(&("tvdb".into(), "999".into())));
}

#[test]
fn extrai_de_objeto_simples() {
    let corpo = r#"{"name":"RefreshSeries","tvdbId":371310}"#;
    let c = vec![CampoExtrair { nome: "cmd".into(), de: "name".into() }];
    let r = extrair(corpo, &c);
    assert_eq!(r.valores, vec![("cmd".to_string(), "RefreshSeries".to_string())]);
}

#[test]
fn corpo_nao_json_nao_inventa_valor() {
    let r = extrair("isso nao e json", &campos());
    assert!(r.valores.is_empty(), "nao pode inventar valor de corpo invalido");
    assert_eq!(r.itens_descartados, 1, "e tem que REPORTAR que descartou");
}

#[test]
fn campo_ausente_nao_quebra() {
    let corpo = r#"[{"tvdbId":1}]"#;
    let r = extrair(corpo, &campos());
    // so' o tvdb existe; os outros dois nao aparecem, e nada quebra
    assert_eq!(r.valores.len(), 1);
    assert_eq!(r.valores[0].0, "tvdb");
}

#[test]
fn json_truncado_nao_extrai_parcial_fingindo_que_deu_certo() {
    // exatamente o corpo REAL truncado em 4096 (corta no meio do objeto)
    let truncado = r#"[{"tvdbId":371310,"title":"Mushoku","alternateTitles":[{"t":"x"},{"t":"y"#;
    let r = extrair(truncado, &campos());
    assert!(
        r.valores.is_empty(),
        "com o corpo truncado a extracao NAO devolve nada — e reporta o descarte em vez de \
         devolver ids soltos de um JSON invalido (foi o que a regex fazia, e estava errado)"
    );
    assert_eq!(r.itens_descartados, 1);
}

/// O teste que fixa o achado da etapa 3: a ordem das operacoes.
#[test]
fn extrair_tem_que_ser_antes_do_truncamento() {
    // corpo onde o campo de interesse esta' DEPOIS do teto
    let preenchimento = "x".repeat(5000);
    let corpo = format!(
        r#"[{{"lixo":"{preenchimento}","tvdbId":371310}}]"#
    );
    let cfg = ProxyConfig { max_body_bytes: 64, ..Default::default() };

    // se a extracao rodasse sobre o corpo JA' truncado: nada
    let (recorte, _, truncado, _) = cfg.preparar_corpo(corpo.as_bytes());
    assert!(truncado);
    let depois = extrair(&recorte, &campos());
    assert!(depois.valores.is_empty(), "truncado primeiro perde o campo (o bug medido)");

    // extraindo do COMPLETO (a ordem correta): acha
    let antes = extrair(&corpo, &campos());
    assert!(
        antes.valores.contains(&("tvdb".into(), "371310".into())),
        "extraindo antes do truncamento, o campo aparece — e' a correcao"
    );
}

#[test]
fn a_regra_de_extracao_casa_por_destino_e_rota() {
    let cfg = ProxyConfig {
        extract_fields: vec![RegraExtracao {
            destination: "sonarr".into(),
            path_prefix: "/api/v3/series".into(),
            campos: campos(),
            motivo: "a resposta traz os ids".into(),
        }],
        ..Default::default()
    };

    // casa
    assert!(cfg.extrair_corpo("sonarr:8989", "/api/v3/series", "[]").is_some());
    assert!(cfg.extrair_corpo("sonarr:8989", "/api/v3/series?apikey=x", "[]").is_some());
    // nao casa: outra rota
    assert!(cfg.extrair_corpo("sonarr:8989", "/api/v3/queue", "[]").is_none());
    // nao casa: outro destino
    assert!(cfg.extrair_corpo("jellyfin:8096", "/api/v3/series", "[]").is_none());
}

#[test]
fn por_padrao_nao_extrai_nada() {
    let cfg = ProxyConfig::default();
    assert!(cfg.extrair_corpo("sonarr:8989", "/api/v3/series", "[]").is_none());
}

/// Bug encontrado no exemplo de depuracao: a primeira versao do extrator so' tratava `[]` no
/// INICIO do caminho (`[].tvdbId`). O caminho do transmission/rpc e' `arguments.torrents[].
/// hashString` — lista dentro de um objeto — e devolvia vazio EM SILENCIO.
#[test]
fn extrai_de_lista_dentro_de_objeto() {
    let corpo = r#"{"arguments":{"torrents":[{"hashString":"FA27479E","name":"A"},{"hashString":"B46572A8","name":"B"}]},"result":"success"}"#;
    let c = vec![
        CampoExtrair { nome: "hashString".into(), de: "arguments.torrents[].hashString".into() },
        CampoExtrair { nome: "name".into(), de: "arguments.torrents[].name".into() },
    ];
    let r = extrair(corpo, &c);
    assert_eq!(r.itens_lidos, 4, "2 itens x 2 campos");
    assert!(r.valores.contains(&("hashString".into(), "FA27479E".into())));
    assert!(r.valores.contains(&("name".into(), "B".into())));
}

/// Valor VAZIO nao pode virar chave de correlacao: `downloadId: ""` numa fila vazia nao
/// identifica nada, e usá-lo como ancora faria todas as transacoes vazias colidirem entre si.
#[test]
fn valor_vazio_nao_vira_chave() {
    let corpo = r#"{"records":[{"downloadId":"","seriesId":1},{"downloadId":"ABC","seriesId":2}]}"#;
    let c = vec![CampoExtrair { nome: "hash".into(), de: "records[].downloadId".into() }];
    let r = extrair(corpo, &c);
    assert_eq!(r.valores.len(), 1, "so' o downloadId preenchido entra");
    assert_eq!(r.valores[0].1, "ABC");
}
