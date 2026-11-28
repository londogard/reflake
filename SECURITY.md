# Security Policy & Threat Model

## Reporting a Vulnerability

Please report security issues privately rather than opening a public GitHub issue:

- **GitHub Security Advisories:** Use the ["Report a vulnerability"](https://github.com/londogard/reflake/security/advisories/new) button on this repository.
- **Email:** `hampus.londogard@gmail.com`

We aim to acknowledge reports within **72 hours** and publish coordinated fixes with release notes.

---

## Supported Versions

| Version | Supported |
|---|---|
| `>= 0.7.0` (Format v3) | Yes |
| `< 0.7.0` | No (upgrade to `>= 0.7.0`) |

---

## Threat Model & Architectural Boundaries

Reflake is a **serverless, client-first** versioning engine over POSIX filesystems and cloud object stores (`s3://`, `gs://`, `az://`, `http://`). Understanding what Reflake guarantees — and what your cloud IAM policy owns — is essential for production deployments.

### 1. Tamper Detection & Cryptographic Content Integrity
- **Content-addressed graph:** Every canonical blob, Merkle tree node (`trees/<hash>`), and commit (`commits/<id>.json`) is addressed by its 256-bit **Blake3** digest.
- **Verified reads:**
  - `read_tree_bytes()` verifies every tree node's Blake3 digest before parsing.
  - `read_commit()` re-computes `blake3(canonical_json({message, tree, parents, [author], [metadata]}))` and rejects tampered messages, tree pointers, parent links, authors, or provenance metadata with `IntegrityError`.
  - Full blob reads (`cat`, `iter_cat`, `restore`, `export`), stream writes (`write_blob_stream`), lazy promisor hydration (`_hydrate_from_promisor`), and `fsck --verify-blobs` verify full-payload Blake3 digests before exposing or caching data.
  - *Ranged analytical reads caveat:* `ReflakeFileSystem` (`reflake://`) serves seekable byte-range requests (`ObstoreReader`) so DuckDB/Polars/PyArrow can read individual Parquet row groups without downloading multi-GB files. Ranged reads cannot hash unrequested byte ranges; run `reflake fsck --verify-blobs` when auditing untrusted storage at rest.

### 2. Path Traversal & Ref-Injection Hardening
- **Normalized relative paths:** `normalize_repository_path()` and `Entry` validation reject empty paths, leading slashes, backslashes, `..` traversal segments, NUL bytes (`\x00`), and ASCII control characters (`0x01`–`0x1f`) on both write and read paths.
- **Flat ref names:** Branch, tag, and retention names reject path separators (`/`, `\`), leading `.` or `-`, `..`, `.lock` suffixes, whitespace, and revision operators (`~`, `^`).
- **`ReflakeFileSystem` isolation:** Unregistered local directory names are never opened implicitly via `reflake://<name>@...`; local datasets must be registered explicitly in `dataset_roots` or `REFLAKE_CATALOG`, and self-describing remote URIs (`reflake://s3://...`) normalize prefixes against directory traversal.

### 3. Shared-Bucket Access Control & Untrusted Writers
- **IAM is the authorization boundary:** Because Reflake runs no server or gateway, read/write permissions are enforced directly by your object store's IAM/ACL policies:
  - **Read-only consumers** (analysts, notebooks, CI diff jobs) need only `GetObject` / `ListBucket` permissions.
  - **Immutability hardening:** Production buckets can restrict `DeleteObject` on `blobs/*`, `trees/*`, and `commits/*` exclusively to a dedicated scheduled GC principal while granting pipeline writers `PutObject` + conditional `refs/heads/*` updates.
- **Conditional-write (CAS) enforcement:** Coordination-free safety relies on the object store honoring `If-None-Match` and `If-Match`. Always run `reflake --repo <uri> init --verify-cas` or `fsck --check-cas` when onboarding a non-AWS S3-compatible endpoint; `probe_cas()` fails closed with `StorageError` if conditional headers are ignored.
- **Pointer entries (`kind = "m"`):** External pointer entries store a `source_uri` resolved at read/promote time using the caller's ambient credentials. Only read or `promote` repositories authored by trusted writers within your organization's storage boundary.

### 4. Supply-Chain Provenance
- Core runtime dependencies are minimized to **3 audited Rust-backed wheels** (`blake3`, `msgspec`, `obstore`).
- Releases are built in GitHub Actions, published to PyPI via **OIDC Trusted Publishing** (zero long-lived API tokens), and accompanied by **GitHub Artifact Build Provenance Attestations** (`actions/attest-build-provenance`) + CycloneDX/pip-audit checks.
