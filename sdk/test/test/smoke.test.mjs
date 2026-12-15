// Smoke somente-leitura contra o hub local real: so' roda com
// NERV_SDK_SMOKE=1 (nunca publica evento no hub real). Valida health/schema
// do connect com o token file padrao.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { connect } from '../dist/index.js';

test('smoke: connect le saude/schema do hub local sem publicar nada', async (t) => {
  if (process.env.NERV_SDK_SMOKE !== '1') {
    t.skip('defina NERV_SDK_SMOKE=1 para rodar contra o hub local');
    return;
  }
  const baseUrl = process.env.NERV_SDK_SMOKE_BASE_URL || 'http://127.0.0.1:8097';
  const nerv = await connect({ baseUrl });
  assert.equal(typeof nerv.nodeInfo.version, 'string');
  assert.equal(nerv.nodeInfo.schemaSupported, 1);
});
