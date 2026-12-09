package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/tetral-ai/tetral/api"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: unreached <record file of a whole run>")
		os.Exit(2)
	}
	checked, err := records(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	lines, err := api.Unreached(checked)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	for _, line := range lines {
		say(line + "\n")
	}
	if len(lines) > 0 {
		say(fmt.Sprintf("%d of what the API file declares unreached by the run's %d checked lines\n", len(lines), len(checked)))
		os.Exit(1)
	}
	say(fmt.Sprintf("the run's %d checked lines leave nothing of the API file unreached\n", len(checked)))
}

func say(text string) {
	if _, err := io.WriteString(os.Stdout, text); err != nil {
		os.Exit(2)
	}
}

func records(path string) ([]api.Checked, error) {
	file, err := os.Open(path) //nolint:gosec
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	var checked []api.Checked
	lines := bufio.NewScanner(file)
	for lines.Scan() {
		var line api.Checked
		if err := json.Unmarshal(lines.Bytes(), &line); err != nil {
			return nil, fmt.Errorf("%s: a line that is no record: %w", path, err)
		}
		checked = append(checked, line)
	}
	if err := lines.Err(); err != nil {
		return nil, err
	}
	if len(checked) == 0 {
		return nil, fmt.Errorf("%s holds no record: the run checked nothing against the API file", path)
	}
	return checked, nil
}
