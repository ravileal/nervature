"""Imprime a tabela de entregas lendo direto do SQLite (evidencia do E2E)."""
import sqlite3
import sys

con = sqlite3.connect(sys.argv[1])
con.row_factory = sqlite3.Row
sql = """
SELECT e.id, a.nome AS assinante, e.status, e.tentativas,
       COALESCE(e.ultimo_erro, '') AS erro
FROM entregas e JOIN assinantes a ON a.id = e.assinante_id
ORDER BY e.id
"""
for r in con.execute(sql):
    print(f"- #{r['id']} {r['assinante']:18} status={r['status']:17} tentativas={r['tentativas']} erro={r['erro'][:26]}")
con.close()
