package eventwire

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
)

const (
	ImageExpiredText    = "[image expired]"
	DocumentExpiredText = "[document expired]"
)

type ResolvedAttachment struct {
	MediaType string
	Data      []byte
}

type AttachmentResolver func(attachmentID string) (ResolvedAttachment, bool, error)

func CarriesAttachmentReference(eventType string, payload json.RawMessage) bool {
	switch eventType {
	case eventTypeUserMessage, eventTypeAgentToolResult, eventTypeAgentMCPToolResult, eventTypeUserCustomToolResult:
		return bytes.Contains(payload, []byte(`"attachment_id"`))
	}
	return false
}

func RenderAttachments(eventType string, payload json.RawMessage, resolve AttachmentResolver) (json.RawMessage, error) {
	if !CarriesAttachmentReference(eventType, payload) {
		return payload, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, err
	}
	var blocks []json.RawMessage
	if err := json.Unmarshal(fields["content"], &blocks); err != nil {
		return payload, nil
	}
	changed := false
	for index, raw := range blocks {
		var block struct {
			Type   string `json:"type"`
			Source *struct {
				Type         string `json:"type"`
				AttachmentID string `json:"attachment_id"`
			} `json:"source"`
		}
		if err := json.Unmarshal(raw, &block); err != nil || block.Source == nil || block.Source.Type != "attachment" {
			continue
		}
		attachment, live, err := resolve(block.Source.AttachmentID)
		if err != nil {
			return nil, err
		}
		rendered, err := json.Marshal(renderedBlock(block.Type, attachment, live))
		if err != nil {
			return nil, err
		}
		blocks[index] = rendered
		changed = true
	}
	if !changed {
		return payload, nil
	}
	content, err := json.Marshal(blocks)
	if err != nil {
		return nil, err
	}
	fields["content"] = content
	return json.Marshal(fields)
}

type renderedSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
}

func renderedBlock(blockType string, attachment ResolvedAttachment, live bool) any {
	if !live {
		text := DocumentExpiredText
		if blockType == "image" {
			text = ImageExpiredText
		}
		return struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}{"text", text}
	}
	source := renderedSource{Type: "base64", MediaType: attachment.MediaType, Data: base64.StdEncoding.EncodeToString(attachment.Data)}
	if attachment.MediaType == "text/plain" {
		source = renderedSource{Type: "text", MediaType: attachment.MediaType, Data: string(attachment.Data)}
	}
	return struct {
		Type   string         `json:"type"`
		Source renderedSource `json:"source"`
	}{blockType, source}
}
