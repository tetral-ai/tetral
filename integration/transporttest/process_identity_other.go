//go:build !linux

package transporttest

import "os"

func currentProcessIdentity() (int, string) {
	return os.Getpid(), "unsupported"
}

func processIdentityAlive(_ int, _ string) bool {
	return true
}

func processStartIdentity(_ int) string {
	return "unsupported"
}
