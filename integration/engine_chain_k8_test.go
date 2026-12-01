package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func openImageStream(t *testing.T, c *engineChain, key, session string) func(want int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.entry+"/v1/sessions/"+session+"/events/stream?beta=true", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header = apiKey(key)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	if response.StatusCode != http.StatusOK {
		t.Fatalf("open the stream: %d", response.StatusCode)
	}
	return func(want int) []string { return readImages(response.Body, want) }
}

func readImages(body io.Reader, want int) []string {
	var images []string
	lines := bufio.NewScanner(body)
	lines.Buffer(make([]byte, 1<<20), 16<<20)
	for len(images) < want && lines.Scan() {
		line, ok := strings.CutPrefix(lines.Text(), "data:")
		if !ok {
			continue
		}
		var event struct {
			Type    string `json:"type"`
			Content []struct {
				Source struct {
					Type      string `json:"type"`
					MediaType string `json:"media_type"`
					Data      string `json:"data"`
				} `json:"source"`
			} `json:"content"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(line)), &event) != nil || event.Type != "user.message" {
			continue
		}
		for _, block := range event.Content {
			if block.Source.MediaType == "image/png" {
				images = append(images, block.Source.Type+":"+block.Source.Data)
			}
		}
	}
	return images
}

func TestEngineChainK8AnImageStoredThroughTheAPIIsReadBackThroughTheEventList(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	picture := image.NewRGBA(image.Rect(0, 0, 16, 9))
	for x := range 16 {
		picture.Set(x, x%9, color.RGBA{R: uint8(x * 16), G: 200, B: 40, A: 255})
	}
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, picture); err != nil {
		t.Fatal(err)
	}
	data := base64.StdEncoding.EncodeToString(encoded.Bytes())
	streamed := openImageStream(t, c, key, session)
	sent := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{
		"type": "user.message", "content": []any{map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": data}}},
	}}})
	if sent.status != http.StatusOK {
		t.Fatalf("send the image: %d %s", sent.status, sent.body)
	}
	var stored int
	if err := c.admin.QueryRow(`SELECT count(*) FROM session_attachments WHERE session_id=$1 AND size_bytes=$2`, session, encoded.Len()).Scan(&stored); err != nil || stored != 1 {
		t.Fatalf("stored attachments of %d bytes = %d, %v; want one", encoded.Len(), stored, err)
	}
	if files := c.homeFilesHolding(encoded.String()); len(files) != 1 {
		t.Fatalf("files under the home holding the image's bytes = %v; want the one stored object", files)
	}
	listed := c.call(http.MethodGet, "/v1/sessions/"+session+"/events", apiKey(key), nil)
	if listed.status != http.StatusOK {
		t.Fatalf("list events: %d %s", listed.status, listed.body)
	}
	events, _ := listed.json(t)["data"].([]any)
	var read []string
	for _, event := range events {
		fields, _ := event.(map[string]any)
		if fields["type"] != "user.message" {
			continue
		}
		content, _ := fields["content"].([]any)
		for _, block := range content {
			source, _ := block.(map[string]any)["source"].(map[string]any)
			if source["type"] == "base64" && source["media_type"] == "image/png" {
				read = append(read, source["data"].(string))
			}
		}
	}
	if len(read) != 1 || read[0] != data {
		t.Fatalf("images in the event list: %d, the first equal to the sent bytes %t; want the one image, byte for byte", len(read), len(read) == 1 && read[0] == data)
	}
	if images := streamed(1); len(images) != 1 || images[0] != "base64:"+data {
		t.Fatalf("images on Event Stream's stream: %d, the first equal to the sent bytes %t; want the one image, byte for byte", len(images), len(images) == 1 && images[0] == "base64:"+data)
	}
}
