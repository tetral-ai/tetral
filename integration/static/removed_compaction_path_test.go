package static

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestTheRemovedCompactionPathLeavesNoNameInTheSourceAndItsFieldsStayReserved(t *testing.T) {
	t.Parallel()
	controller := agentcontrollerv1.File_tetral_agent_controller_v1_agent_controller_proto
	removedFields := []string{"prefix_consumption", "compacted_through_message_sequence", "compaction_event_payload_json", "compaction_context"}
	for _, removed := range []struct {
		message string
		numbers []protoreflect.FieldNumber
		names   []string
	}{
		{"WriteRequestEndRequest", []protoreflect.FieldNumber{15, 16, 17, 19}, removedFields},
		{"WriteRequestEndCommitted", []protoreflect.FieldNumber{4}, []string{"compacted"}},
		{"WriteRequestEndDuplicate", []protoreflect.FieldNumber{4}, []string{"compacted"}},
	} {
		message := controller.Messages().ByName(protoreflect.Name(removed.message))
		if message == nil {
			t.Errorf("%s declares no message %s", controller.Path(), removed.message)
			continue
		}
		for _, number := range removed.numbers {
			if !message.ReservedRanges().Has(number) || message.Fields().ByNumber(number) != nil {
				t.Errorf("%s does not keep the removed field number %d reserved", removed.message, number)
			}
		}
		for _, name := range removed.names {
			if !message.ReservedNames().Has(protoreflect.Name(name)) || message.Fields().ByName(protoreflect.Name(name)) != nil {
				t.Errorf("%s does not keep the removed field name %s reserved", removed.message, name)
			}
		}
	}
	removedNames := []string{"RequestEndCompacted", "PrefixConsumptionDraft", "usableModelInputTokens", "CompactionKeepTokens",
		"CompactionSummaryOutputTokens", "CompactionCheckpointMaxBytes", "compactionContextLimitFailure"}
	for _, message := range removedNames[:2] {
		if controller.Messages().ByName(protoreflect.Name(message)) != nil {
			t.Errorf("%s still declares the removed message %s", controller.Path(), message)
		}
	}
	for _, field := range removedFields {
		var joined string
		for _, word := range strings.Split(field, "_") {
			joined += strings.ToUpper(word[:1]) + word[1:]
		}
		removedNames = append(removedNames, field, joined, strings.ToLower(joined[:1])+joined[1:])
	}

	root := finalArchitectureEngineRoot(t)
	reservedLine := regexp.MustCompile(`^\s*reserved\s`)
	compactedWord := regexp.MustCompile(`\bcompacted\b`)
	var found []string
	scanned := 0
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel := finalArchitectureRel(t, root, path)
		if entry.IsDir() {
			switch entry.Name() {
			case ".git", ".claude", ".wrangler", "bin", "dist", "gen", "node_modules", "target", "vendor":
				return filepath.SkipDir
			}
			if rel == "services/agent-runtime/crates/protocol/src" {
				return filepath.SkipDir
			}
			return nil
		}
		switch filepath.Ext(path) {
		case ".go", ".rs", ".ts", ".proto", ".md", ".json":
		default:
			return nil
		}
		if strings.HasSuffix(path, ".pb.go") || rel == "integration/static/removed_compaction_path_test.go" {
			return nil
		}
		text, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		scanned++
		ofTheProtocol := filepath.Ext(path) == ".proto"
		for number, line := range strings.Split(string(text), "\n") {
			if ofTheProtocol && reservedLine.MatchString(line) {
				continue
			}
			for _, name := range removedNames {
				if strings.Contains(line, name) {
					found = append(found, fmt.Sprintf("%s:%d names %s", rel, number+1, name))
				}
			}
			if ofTheProtocol && compactedWord.MatchString(line) {
				found = append(found, fmt.Sprintf("%s:%d declares compacted", rel, number+1))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scan the source under %s: %v", root, err)
	}
	if len(found) > 0 || scanned < 1000 {
		t.Fatalf("the %d scanned source files hold what the removed compaction path named:\n%s", scanned, strings.Join(found, "\n"))
	}
}
