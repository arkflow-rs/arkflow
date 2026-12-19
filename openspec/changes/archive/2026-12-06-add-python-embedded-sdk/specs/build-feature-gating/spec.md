## ADDED Requirements

### Requirement: The ai-vector family SHALL have a rustls TLS twin for embedded hosts
The workspace SHALL define `ai-vector-rustls` on `arkflow-plugin` as a twin of `ai-vector` that enables `dep:sqlx` with the `tls-rustls` backend (the base sqlx workspace dependency carries no TLS backend; `ai-vector` re-adds `tls-native-tls`). The default feature set SHALL NOT enable `ai-vector-rustls`, and embedded hosts (the Python SDK wheel) SHALL use the twin so their build graph needs no OpenSSL. When both TLS features are unified in one build graph, the standalone binary's sqlx TLS behavior SHALL remain native-tls (sqlx prefers native-tls).

#### Scenario: Wheel build uses rustls without OpenSSL
- **WHEN** `arkflow-py` is built with `ai-vector-rustls` on manylinux
- **THEN** the build succeeds without OpenSSL headers and `openssl-sys` does not appear in the dependency graph

#### Scenario: Default builds keep native-tls
- **WHEN** the standalone binary builds with default features
- **THEN** sqlx TLS resolves through native-tls exactly as before the twin was added
