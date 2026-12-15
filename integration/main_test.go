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
