// Offline unit tests for the signature helpers (no hub required).
//
// The three expected values are the shared cross-language contract; the same
// strings live in tests/signature_vectors.rs (Rust reference) and
// packages/python/tests/test_signature.py. If the implementations drift apart,
// whichever one changed fails here.
import test from 'node:test';
import assert from 'node:assert/strict';

import { signPayload, verifyDeliverySignature } from '../dist/esm/index.js';

const SECRET = 'shared-vector-secret';

const VECTORS = [
  {
    name: 'simple JSON body',
    body: '{"title":"hello","count":1}',
    expected: 'sha256=1a7ee7637482254acf1a219fc564033b5824ee012bf857d4d6960fbdd7ea7f46',
  },
  {
    name: 'non-ASCII UTF-8 body',
    body: 'olá, 世界 — café',
    expected: 'sha256=c1d18fed87c1c08e3c6be675ac6b1bf3c7f329ef0c0ea9f520b804a413bcd1ad',
  },
  {
    name: 'empty body',
    body: '',
    expected: 'sha256=092d0e58dcde35f9641e53be782cd12d4fdff4e6a515ec9556d66527513a6dfe',
  },
];

for (const { name, body, expected } of VECTORS) {
  test(`signPayload ${name}`, () => {
    assert.equal(signPayload(SECRET, body), expected);
  });

  test(`verifyDeliverySignature accepts ${name}`, () => {
    assert.equal(verifyDeliverySignature(SECRET, body, expected), true);
  });
}

test('verifyDeliverySignature rejects a tampered body', () => {
  const { body, expected } = VECTORS[0];
  assert.equal(verifyDeliverySignature(SECRET, `${body} `, expected), false);
});

test('verifyDeliverySignature rejects the wrong secret', () => {
  const { body, expected } = VECTORS[0];
  assert.equal(verifyDeliverySignature('another-secret', body, expected), false);
});

test('verifyDeliverySignature rejects a missing sha256= prefix', () => {
  const { body, expected } = VECTORS[0];
  assert.equal(verifyDeliverySignature(SECRET, body, expected.slice('sha256='.length)), false);
});

test('verifyDeliverySignature rejects a non-hex digest', () => {
  assert.equal(verifyDeliverySignature(SECRET, VECTORS[0].body, 'sha256=zzzz'), false);
});
