package protocol

import (
	"encoding/base64"
	"strconv"
)

const (
	McpArgumentsJSONBytes = mcpArgumentsJSONBytes
	McpCallSSEJSONBytes   = mcpCallSSEJSONBytes
)

type McpCallInput struct {
	Server    string
	Tool      string
	Arguments RawObject
}

func DecodeMcpCallInput(data []byte) (McpCallInput, error) {
	input, _, err := decodeJSON(data, func(d *decoder, ptr string, v *value) McpCallInput {
		o := d.object(ptr, v)
		in := McpCallInput{
			Server:    required(o, "server", stringWith(minLength(1))),
			Tool:      required(o, "tool", stringWith(minLength(1))),
			Arguments: required(o, "arguments", rawObject),
		}
		o.closed()
		return in
	})
	return input, err
}

type McpBinary struct {
	Image    bool
	MimeType string
	Data     []byte
}

type McpImageReference struct {
	AttachmentRef string
	SizeBytes     int64
}

const mcpUnknownMimeType = "application/octet-stream"

func (r ReceivedToolStatus) McpBinaries() ([]McpBinary, error) {
	content := r.mcpContent()
	if content == nil {
		return nil, nil
	}
	var binaries []McpBinary
	for i, block := range content.items {
		holder, key, image, ok := mcpBinaryOf(block)
		if !ok {
			continue
		}
		data, _ := holder.get(key)
		decoded, err := base64.StdEncoding.Strict().DecodeString(data.text)
		if err != nil {
			return nil, invalid("/result/result/content/"+strconv.Itoa(i), "invalid base64")
		}
		binaries = append(binaries, McpBinary{Image: image, MimeType: mcpMimeType(holder), Data: decoded})
	}
	return binaries, nil
}

func (r ReceivedToolStatus) WithMcpImages(references []Optional[McpImageReference]) (ReceivedToolStatus, error) {
	binaries, err := r.McpBinaries()
	if err != nil {
		return ReceivedToolStatus{}, err
	}
	if len(binaries) != len(references) {
		return ReceivedToolStatus{}, invalid("/result/result/content", "the image references do not match the result's binary content")
	}
	if len(binaries) == 0 {
		return r, nil
	}
	content := r.mcpContent()
	items := make([]*value, 0, len(content.items))
	next := 0
	for _, block := range content.items {
		holder, key, _, ok := mcpBinaryOf(block)
		if !ok {
			items = append(items, block)
			continue
		}
		binary, reference := binaries[next], references[next]
		next++
		if !reference.Set {
			text := "[Binary MCP content omitted: " + binary.MimeType + ", " + strconv.Itoa(len(binary.Data)) + " bytes]"
			items = append(items, &value{kind: kindObject, members: []member{
				{key: "type", value: stringValue("text")},
				{key: "text", value: stringValue(text)},
			}})
			continue
		}
		stored := &value{kind: kindObject, members: make([]member, 0, len(holder.members)+1)}
		for _, m := range holder.members {
			if m.key != key {
				stored.members = append(stored.members, m)
				continue
			}
			stored.members = append(stored.members,
				member{key: "attachment_ref", value: stringValue(reference.Value.AttachmentRef)},
				member{key: "size_bytes", value: &value{kind: kindNumber, text: strconv.FormatInt(reference.Value.SizeBytes, 10)}})
		}
		if holder != block {
			stored = replaceMember(block, "resource", stored)
		}
		items = append(items, stored)
	}
	helper, _ := r.tree.get("result")
	inner, _ := helper.get("result")
	replaced := *content
	replaced.items = items
	r.tree = replaceMember(r.tree, "result", replaceMember(helper, "result", replaceMember(inner, "content", &replaced)))
	return r, nil
}

func (r ReceivedToolStatus) mcpContent() *value {
	helper, ok := r.tree.get("result")
	if !ok || helper.kind != kindObject {
		return nil
	}
	if tool, ok := helper.get("tool"); !ok || tool.kind != kindString || tool.text != ToolMCP {
		return nil
	}
	inner, ok := helper.get("result")
	if !ok || inner.kind != kindObject {
		return nil
	}
	content, ok := inner.get("content")
	if !ok || content.kind != kindArray {
		return nil
	}
	return content
}

func mcpBinaryOf(block *value) (*value, string, bool, bool) {
	if block.kind != kindObject {
		return nil, "", false, false
	}
	t, ok := block.get("type")
	if !ok || t.kind != kindString {
		return nil, "", false, false
	}
	holder, key := block, "data"
	switch t.text {
	case "image", "audio":
	case "resource":
		resource, ok := block.get("resource")
		if !ok || resource.kind != kindObject {
			return nil, "", false, false
		}
		holder, key = resource, "blob"
	default:
		return nil, "", false, false
	}
	data, ok := holder.get(key)
	if !ok || data.kind != kindString {
		return nil, "", false, false
	}
	return holder, key, t.text != "audio", true
}

func mcpMimeType(holder *value) string {
	if mime, ok := holder.get("mimeType"); ok && mime.kind == kindString {
		return mime.text
	}
	return mcpUnknownMimeType
}

func stringValue(s string) *value { return &value{kind: kindString, text: s} }
