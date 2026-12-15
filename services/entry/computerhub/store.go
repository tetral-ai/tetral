package computerhub

import "github.com/tetral-ai/tetral/internal/hubstore"

func (h *clientHandler) store() *hubstore.Store {
	store := &hubstore.Store{Database: h.Database, MinCLIVersion: h.MinCLIVersion}
	if h.Streams != nil {
		store.Replica = h.Streams.replica
	}
	return store
}

func (h *instanceHandler) store() *hubstore.Store {
	return &hubstore.Store{Database: h.Database, MaxCredentialLifetime: h.MaxCredentialLifetime, RecommendedCLIVersion: h.RecommendedCLIVersion}
}

func (s *Streams) store() *hubstore.Store {
	return &hubstore.Store{Database: s.database, Replica: s.replica}
}

func (e *InstanceEvents) store() *hubstore.Store {
	return &hubstore.Store{Database: e.database, RecommendedCLIVersion: e.recommendedCLI}
}

func (e *RequestEvents) store() *hubstore.Store {
	return &hubstore.Store{Database: e.database}
}
