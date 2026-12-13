package storage

import "time"

const DurablePrecision = time.Microsecond

func Now() time.Time {
	return time.Now().UTC().Truncate(DurablePrecision)
}
