"""Offline unit tests for the signature helpers (stdlib unittest, no hub).

Run from the repository root:

    python -m unittest discover -s packages/python/tests -p 'test_*.py'

The three expected values are the shared cross-language contract; the same
strings live in tests/signature_vectors.rs (Rust reference) and
packages/npm/test/signature.test.mjs. If the implementations drift apart,
whichever one changed fails here.
"""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from nervature import sign, verify_delivery_signature  # noqa: E402

SECRET = "shared-vector-secret"

VECTORS = [
    (
        "simple JSON body",
        '{"title":"hello","count":1}',
        "sha256=1a7ee7637482254acf1a219fc564033b5824ee012bf857d4d6960fbdd7ea7f46",
    ),
    (
        "non-ASCII UTF-8 body",
        "olá, 世界 — café",
        "sha256=c1d18fed87c1c08e3c6be675ac6b1bf3c7f329ef0c0ea9f520b804a413bcd1ad",
    ),
    (
        "empty body",
        "",
        "sha256=092d0e58dcde35f9641e53be782cd12d4fdff4e6a515ec9556d66527513a6dfe",
    ),
]


class SignatureVectorsTest(unittest.TestCase):
    def test_sign_matches_vectors(self) -> None:
        for name, body, expected in VECTORS:
            with self.subTest(name=name):
                self.assertEqual(sign(SECRET, body), expected)

    def test_verify_accepts_vectors(self) -> None:
        for name, body, expected in VECTORS:
            with self.subTest(name=name):
                self.assertTrue(verify_delivery_signature(SECRET, body, expected))


class VerifyNegativeTest(unittest.TestCase):
    def setUp(self) -> None:
        _, self.body, self.expected = VECTORS[0]

    def test_rejects_tampered_body(self) -> None:
        self.assertFalse(verify_delivery_signature(SECRET, self.body + " ", self.expected))

    def test_rejects_wrong_secret(self) -> None:
        self.assertFalse(verify_delivery_signature("another-secret", self.body, self.expected))

    def test_rejects_missing_prefix(self) -> None:
        self.assertFalse(verify_delivery_signature(SECRET, self.body, self.expected[len("sha256="):]))

    def test_rejects_non_hex_digest(self) -> None:
        self.assertFalse(verify_delivery_signature(SECRET, self.body, "sha256=zzzz"))


if __name__ == "__main__":
    unittest.main()
