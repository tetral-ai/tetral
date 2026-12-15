package transportsecurity

func ReloadFailureCount(o *Owner) uint64 { return o.reloadFailures.Load() }

func Refresh(o *Owner) bool { return o.refresh() }
