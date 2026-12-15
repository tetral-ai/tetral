# transportsecurity

Loads TLS material from files and keeps the current complete generation for
the database, object-store and NATS clients.

- A certificate and key are optional together: without them a generation only
  verifies servers; with them it also presents a client certificate.
- `Open` validates the first material before it starts watching the files. The
  caller owns `Close`; the context passed to `Open` bounds startup only.
- Every 250 ms the owner looks at the files' resolved paths, sizes and times of
  last write, and reads and parses them again only when one of these changed,
  while the last read failed, within two seconds of a write (a second write in
  the same step of the file system's clock would otherwise be missed) or once
  the current generation has expired.
- A malformed update keeps the previous generation. Every handshake still checks
  that generation's expiry, so keeping it never extends validity.
- A trust anchor past its validity is left out of a generation instead of
  invalidating it, so a CA that expires during a planned overlap does not
  disable the generation that holds the new CA. A not-yet-valid anchor makes
  the update invalid; the last good generation stays until a later update.
- Without a leaf, a generation admits handshakes until its last anchor expires;
  with one, until its verified chain leaves its validity period.
- A pool that keeps a connection open checks, before each later operation, the
  generation it got with `ClientTLSConfigSnapshot`.
- `SetActivationObserver` hooks leaf renewal; `SetTrustActivationObserver`
  hooks a CA change separately, so established calls survive a leaf renewal
  under an unchanged issuer. `Close` withdraws both and waits for a running one.
