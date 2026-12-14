---
default: patch
---

# Refuse to seal a body that no reader opens

`seal_to_body` and `encrypt_body` sealed a body whose Base64 text was above `MAX_SEALED_BODY_BYTES`, and the reader then refused that body with the correct key. The two producers now refuse such a body by its length, before the encryption: `seal_to_body` with `SealError::Invalid`, and `encrypt_body` with the new `DocError::Seal`. The new function `seal_error::sealed_text_fits` holds the rule.
