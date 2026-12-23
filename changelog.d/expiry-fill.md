### New

- The record's `expiresAt` (the attribute instance's) and `entityExpiresAt` (the entity's, on each of its records as
  its Scope is), NGSI-LD's, filled from the history as the notifications give them (the entity's from coraine's
  `expiresAtHistory`). An expiry itself is the deletion
  the broker reports when it removes what expired (coraine). ([The record](doc/records.md#members))

### Changed behaviour

- The sink interface is version 6 (`expiresAt`, `entityExpiresAt` in the record): a sink built for an earlier version
  is refused - rebuild it. ([Writing a sink](doc/writing-a-sink.md))

### Fixed

- An NGSI-LD entity's `expiresAt` is no attribute record any longer (it was one on every notification, keyed by its
  arrival), and an attribute instance's `expiresAt` no sub-attribute.
