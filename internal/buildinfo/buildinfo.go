package buildinfo

import (
	"fmt"
	"io"
)

var Version = "dev"

func Answers(args []string, out io.Writer) bool {
	if len(args) != 1 || args[0] != "--version" {
		return false
	}
	_, _ = fmt.Fprintln(out, Version)
	return true
}
