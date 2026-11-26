# internal/eventwire

## Design notes

### `public_event.go`

#### `PublicEventTypes`

PublicEventTypes returns the Engine event producer set owned by this
projection. The compatibility gate derives its required fixtures from this
set and the frozen SDK registry rather than copying the SDK union.
