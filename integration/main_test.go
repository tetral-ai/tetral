package integration

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"testing"

	"github.com/tetral-ai/tetral/internal/testvector"
)

const testsStartedPerCore = 5

// This package pins vectors other components read; see testvector.Main.
// Unless -parallel is given, it lets more tests start beside each other than
// besideOtherTests lets chains run, so that limit and not the number of
// cores decides how many chains run at once.
func TestMain(m *testing.M) {
	flag.Parse()
	given := false
	flag.Visit(func(set *flag.Flag) { given = given || set.Name == "test.parallel" })
	if !given {
		if err := flag.Set("test.parallel", strconv.Itoa(testsStartedPerCore*runtime.NumCPU())); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	code := testvector.Run(m)
	removeTheFilesOfTheRun()
	os.Exit(code)
}
