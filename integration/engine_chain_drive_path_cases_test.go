package integration

import (
	"encoding/json"
	"net/http"
	"net/url"
	"testing"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

func TestEngineAnswersEveryEngineDirectionCaseOfDrivePathsAsTheCaseFileStates(t *testing.T) {
	besideOtherTests(t)
	file, err := enginetest.LoadBehaviourCases()
	if err != nil {
		t.Fatal(err)
	}
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	ran := 0
	for _, shared := range file.Cases {
		if shared.Direction != "engine" || shared.Section != "Drive paths" {
			continue
		}
		ran++
		bound := enginetest.NewBindings(file.Contents)
		bound.Connection = laptop.machine.ConnectionID
		drives := map[string]string{}
		holds := func(with map[string]any) {
			t.Helper()
			content, err := bound.Content(with["content"].(string))
			if err != nil {
				t.Fatal(err)
			}
			path := with["path"].(string)
			objectOf(t, "the case "+shared.Name+": hold "+path, c.callForm("/v1/drives/"+drives[with["drive"].(string)]+"/files", v.key,
				map[string]string{"path": path}, map[string][]byte{"file": content}), http.StatusCreated)
		}
		for _, given := range shared.Given {
			switch given.State {
			case "instance":
				bound.Bind("instance", given.With["instance"].(string), laptop.instance)
			case "live_connection":
				if given.With["mount"] != true {
					t.Fatalf("the case %s starts from a connection that does not mount, which this test does not bring about", shared.Name)
				}
			case "prepared_binding":
				var listed []any
				for _, entry := range given.With["drives"].([]any) {
					drive := entry.(map[string]any)
					id := c.createDrive(v.key)
					drives[drive["drive"].(string)] = id
					bound.Bind("drive", drive["drive"].(string), id)
					listed = append(listed, map[string]any{"drive_id": id, "access": drive["access"]})
				}
				session, _ := c.createSessionWith(v.key, map[string]any{"agent": v.agent, "vault_ids": []any{}, "drives": listed,
					"computers": []any{map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"}}})
				bound.Bind("session", given.With["session"].(string), session)
				bound.Bind("binding", given.With["binding"].(string), laptop.preparedFor(session))
			case "drive_file":
				holds(given.With)
			default:
				t.Fatalf("the case %s starts from the state %s, which this test does not bring about", shared.Name, given.State)
			}
		}
		for at, step := range shared.Steps {
			if step.Stimulus == "other_writer_commits" {
				holds(step.With)
				continue
			}
			if step.Request == nil || step.Answer == nil || step.Request.Credential != "" || step.Request.DeclaresBytes != nil || step.Answer.Content != nil {
				t.Fatalf("step %d of the case %s is not a request with its answer or another writer's commit, which is all this test brings about", at+1, shared.Name)
			}
			target, err := bound.ExpandString(step.Request.Path)
			if err != nil {
				t.Fatal(err)
			}
			query := url.Values{}
			for name, value := range step.Request.Query {
				expanded, err := bound.ExpandString(value)
				if err != nil {
					t.Fatal(err)
				}
				query.Set(name, expanded)
			}
			if len(query) != 0 {
				target += "?" + query.Encode()
			}
			var body []byte
			header := http.Header{}
			for name, value := range step.Request.Headers {
				header.Set(name, value)
			}
			if step.Request.Content != "" {
				if body, err = bound.Content(step.Request.Content); err != nil {
					t.Fatal(err)
				}
			}
			if step.Request.Body != nil {
				expanded, err := bound.Expand(step.Request.Body)
				if err != nil {
					t.Fatal(err)
				}
				if body, err = json.Marshal(expanded); err != nil {
					t.Fatal(err)
				}
				header.Set("Content-Type", "application/json")
			}
			answer, err := laptop.machine.CLI.Request(laptop.ctx, step.Request.Method, target, header, body)
			if err != nil {
				t.Fatalf("step %d of the case %s: %v", at+1, shared.Name, err)
			}
			if answer.Status != step.Answer.Status {
				t.Fatalf("step %d of the case %s is answered %d %s; want %d", at+1, shared.Name, answer.Status, answer.Body, step.Answer.Status)
			}
			if step.Answer.Body == nil {
				continue
			}
			got, err := enginetest.DecodeJSON(answer.Body)
			if err != nil {
				t.Fatalf("step %d of the case %s is answered with no JSON: %v", at+1, shared.Name, err)
			}
			if err := bound.Match(step.Answer.Body, got); err != nil {
				t.Fatalf("step %d of the case %s is answered %s, which the case does not state: %v", at+1, shared.Name, answer.Body, err)
			}
		}
	}
	if ran < 4 {
		t.Fatalf("the case file holds %d Engine-direction cases of Drive paths; want at least the rule's own case, the one of a file above or below another that differs in case, the generated one and the one of a folder that ends", ran)
	}
}
