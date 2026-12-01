# internal/release

Owns the immutable records of a release and the transitions between them. It
publishes nothing: the release workflow (`.github/workflows/engine-release.yml`)
and `scripts/release-*.sh` write the validated records to Git, GitHub and the
OCI registry after the protected `release` environment approves a transition.

A version moves through these states, each read back from the published
records by `Reconstruct`:

```text
absent -> reserved -> candidate -> authorized -> partially_promoted -> released
                      candidate -> superseded | revoked
```

- A reservation binds a version to one source commit.
- A candidate names the three images by digest, their base images, and the
  database schema identity of its source.
- An authorization names one candidate by digest; promotion copies the
  candidate's images to their final tags without rebuilding them, tags the
  source commit and publishes a GitHub prerelease holding `candidate.json`
  and `authorization.json`.
- The database identity of a candidate is the last entry of
  `internal/schemaidentity`'s history at the candidate's source.
