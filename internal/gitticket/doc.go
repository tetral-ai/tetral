// Package gitticket owns opaque Git proxy capability tokens and their durable lifecycle.
//
// OWNS:
//   - Table computer_git_tickets: a cloud computer's tickets, live or revoked.
//     IssueComputerTicket, in computer-hub's git-ticket transaction, revokes
//     the computer's live ticket and stores a new live one, so a computer has
//     at most one live ticket (partial unique index); the raw token is
//     returned once. PostgreSQLComputerTicketStore.FindByTokenHash reads one
//     for git-proxy as a Ticket with ComputerID set, whose repositories are
//     the only ones it reaches.
//   - The Ticket durable domain type and the state vocabulary: StatusLive and
//     StatusRevoked, the state column of computer_git_tickets.
//   - The capability-token format: a 256-bit token (TokenBytes=32) encoded
//     base64url without padding, always TokenChars=43 characters; carried in the
//     HeaderName request header and persisted only as its 32-byte SHA-256
//     token_hash. The raw token is never stored.
//   - The read-path row-level-security handshake: FindByTokenHash runs a
//     read-only transaction that sets the tetral.git_ticket_lookup GUC so the
//     SELECT-only policy on the table admits a hash lookup made before the
//     caller knows which workspace owns the ticket.
//
// INVARIANTS:
//   - The proxy honors a token only while its row is live.
//
// UPDATE-WITH:
//
//	internal/gitticket/computer_store.go (IssueComputerTicket, PostgreSQLComputerTicketStore, StatusRevoked);
//	internal/gitticket/token.go (StatusLive, token/hash format and bounds);
//	internal/storage/postgresql_computer_schema.go (computer_git_tickets and its live partial unique index);
//	services/computer-hub/client_git_ticket.go (the git-ticket route that issues computer tickets);
//	services/git-proxy/ticket.go (TicketValidator.Validate).
package gitticket
