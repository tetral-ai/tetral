package gitproxy

import (
	"context"
	"crypto/subtle"
	"errors"

	"github.com/tetral-ai/tetral/internal/gitticket"
)

const DefaultDrainGraceSeconds = 1800

var ErrTicketUnauthorized = errors.New("git capability ticket is unauthorized")

type TicketStore interface {
	FindByTokenHash(context.Context, []byte) (*gitticket.Ticket, error)
}

// TicketValidator accepts only a live computer ticket from ComputerStore.
type TicketValidator struct {
	ComputerStore TicketStore
}

func (v TicketValidator) Validate(ctx context.Context, token string) (*gitticket.Ticket, error) {
	if err := gitticket.ValidateToken(token); err != nil {
		return nil, ErrTicketUnauthorized
	}
	hash, err := gitticket.HashToken(token)
	if err != nil {
		return nil, ErrTicketUnauthorized
	}
	if v.ComputerStore == nil {
		return nil, ErrTicketUnauthorized
	}
	row, err := v.ComputerStore.FindByTokenHash(ctx, hash)
	if err != nil {
		return nil, ErrTicketUnauthorized
	}
	if subtle.ConstantTimeCompare(row.TokenHash, hash) != 1 {
		return nil, ErrTicketUnauthorized
	}
	if row.Status != gitticket.StatusLive {
		return nil, ErrTicketUnauthorized
	}
	return row, nil
}
