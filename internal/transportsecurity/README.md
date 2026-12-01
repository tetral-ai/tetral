# transportsecurity

Loads TLS material from files and keeps the current complete generation for
the database, object-store and NATS clients and the services' own listeners.

- A certificate and key are optional together: without them a generation only
  verifies servers; with them it also serves mutual TLS.
- `Open` validates the first material before it starts watching the files. The
  caller owns `Close`; the context passed to `Open` bounds startup only.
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
