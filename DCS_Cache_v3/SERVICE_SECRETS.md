# Windows protected service credentials

The Rust executable accepts `--secrets-file <absolute path>` / `DCS_SECRET_FILE`, or `secrets_file` in a service profile. The provided PS5.1 helper creates a machine-scoped DPAPI file with restricted directory/file ACLs. Credentials stay out of the service command line and nonsecret profile.

Choose the approved service identity explicitly. From an operator's Windows PowerShell5.1 session, obtain credentials locally, for example:

```powershell
$reader = Read-Host 'Reader token' -AsSecureString
$sql = Read-Host 'SQL connection string' -AsSecureString
.\scripts\protect-service-secrets.ps1 -Path C:\ProgramData\DcsCacheSecrets\service.dpapi -ServiceIdentity 'DOMAIN\approved-cache-account' -Secrets @{ reader_token=$reader; sql_connection=$sql }
```

Supported fields are `reader_token`, `writer_token`, `replication_token`, `admin_token`, `sql_connection`. Unknown fields and empty/oversized credentials are rejected. Use a new/empty dedicated directory. The helper refuses to change ACLs on unrelated nonempty directories, rejects reparse-point traversal, and supports `-WhatIf`. Existing files require `-Force` for explicit rotation. It writes/flushed ciphertext to a unique temporary file and atomically replaces the target.

ACLs grant the provisioning identity, SYSTEM and Administrators full control, and the selected service identity read/execute. When provisioning and service identities are distinct, the service receives no write grant. Provision under an approved operator identity and qualify actual service access. The source code does not assume the production identity has already been selected.

Machine-scoped DPAPI can be decrypted by processes on the same machine that obtain the encrypted data; **file ACLs are essential**. It is not a substitute for access control or an enterprise vault. Reprovision from approved original credentials when moving machines; a copied blob alone is not a portable backup. These scope properties are documented by [Microsoft's DataProtectionScope reference](https://learn.microsoft.com/en-us/dotnet/api/system.security.cryptography.dataprotectionscope?view=netframework-4.8.1).

The runtime checks the versioned envelope, bounded size and an additional SHA256 payload checksum before deserializing a strict credential document. Corrupt/unreadable/unsupported files fail startup; they do not fall back to anonymous operation. Native DPAPI decryption disables UI and clears/frees its temporary native plaintext allocation. Application credential strings necessarily remain in process memory while used. The API's ownership and noninteractive rules are described in [CryptUnprotectData](https://learn.microsoft.com/en-us/windows/win32/api/dpapi/nf-dpapi-cryptunprotectdata).

The file is `DCS-DPAPI-1:` followed by ciphertext hex. Protected plaintext is eight-byte `DCSSEC1\0`, SHA256 of the following UTF8 JSON, then that JSON (maximum16KiB). Additional DPAPI entropy is the public domain separator `DCS_CACHE_SECRETS_V1`. File size is capped64KiB. These values identify the provider format; the entropy is not an additional password. Do not hand-edit ciphertext or write a plaintext credentials JSON file as an intermediate step.

Credentials load at startup; rotate/restart through a tested deployment procedure. The monitor's `-TokenFile` uses its own user-DPAPI token format and is **not** this service credential file. Give monitoring its separate least-privilege Reader credential under the monitoring identity.

Checks: `powershell.exe -NoProfile -File scripts/test-config.ps1` exercises real .NET-to-Rust DPAPI interoperability, ACL allow-list/read-only service grants, corrupt-file failure, redaction, environment precedence and real Reader/Admin HTTP authentication. It runs the owned HTTP fixture as the development user, not the target production service identity. Actual SCM/account/SQL/TLS qualification remains HOST-02/SQL-01/TEST-10.
