# transporttest

TLS fixtures for the store and broker clients' tests.

The MinIO fixture keeps retired certificate generations outside MinIO's
certificate directory, because MinIO takes every subdirectory there as another
SNI identity and would go on offering an old certificate. `Reload` sends the
pinned MinIO release's reload signal after a complete leaf and key are in
place; tests then observe a fresh handshake.
