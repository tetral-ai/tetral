package sessionevent

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"math"
	"strings"

	"golang.org/x/image/webp"

	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/imagestore/pdfcount"
)

const (
	ContentBlockTypeImage    = "image"
	ContentBlockTypeDocument = "document"

	SourceTypeBase64     = "base64"
	SourceTypeText       = "text"
	SourceTypeAttachment = "attachment"

	MediaTypePDF       = "application/pdf"
	MediaTypePlainText = "text/plain"

	ImageBase64ByteLimit = 10_000_000
	ImageEdgePixelLimit  = 8000
	ImagePatchLimit      = 30_000
	ImagePatchEdgePixels = 32
	PDFByteLimit         = 10_485_760
	EventTextByteLimit   = 1_000_000
)

var imageMediaTypes = []string{"image/jpeg", "image/png", "image/gif", "image/webp"}

type ContentSource struct {
	Type         string
	MediaType    string
	Data         string
	AttachmentID string
	SizeBytes    int64
}

func (s ContentSource) MarshalJSON() ([]byte, error) {
	if s.Type == SourceTypeAttachment {
		return json.Marshal(struct {
			Type         string `json:"type"`
			AttachmentID string `json:"attachment_id"`
			MediaType    string `json:"media_type"`
			SizeBytes    int64  `json:"size_bytes"`
		}{s.Type, s.AttachmentID, s.MediaType, s.SizeBytes})
	}
	return json.Marshal(struct {
		Type      string `json:"type"`
		MediaType string `json:"media_type"`
		Data      string `json:"data"`
	}{s.Type, s.MediaType, s.Data})
}

type preparedAttachment struct {
	block        int
	mediaType    string
	data         []byte
	pdfPageCount *int32
	upload       imagestore.Uploaded
}

func decodeSourcedBlock(blockType string, fields map[string]json.RawMessage) (ContentBlock, error) {
	for field := range fields {
		if field != "type" && field != "source" {
			return ContentBlock{}, &ValidationError{Message: "unknown " + blockType + " block field " + field}
		}
	}
	rawSource, ok := fields["source"]
	if !ok {
		return ContentBlock{}, &ValidationError{Message: blockType + " block source is required"}
	}
	var sourceFields map[string]json.RawMessage
	if err := json.Unmarshal(rawSource, &sourceFields); err != nil || sourceFields == nil {
		return ContentBlock{}, &ValidationError{Message: blockType + " block source must be an object"}
	}
	var source ContentSource
	for _, field := range []struct {
		name   string
		target *string
	}{{"type", &source.Type}, {"media_type", &source.MediaType}, {"data", &source.Data}} {
		raw, ok := sourceFields[field.name]
		if !ok {
			return ContentBlock{}, &ValidationError{Message: blockType + " block source." + field.name + " is required"}
		}
		if err := json.Unmarshal(raw, field.target); err != nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return ContentBlock{}, &ValidationError{Message: blockType + " block source." + field.name + " must be a string"}
		}
		if field.name == "type" {
			if err := admitSourceType(blockType, source.Type); err != nil {
				return ContentBlock{}, err
			}
		}
	}
	for field := range sourceFields {
		if field != "type" && field != "media_type" && field != "data" {
			return ContentBlock{}, &ValidationError{Message: "unknown " + blockType + " block source field " + field}
		}
	}
	return ContentBlock{Type: blockType, Source: &source}, nil
}

func admitSourceType(blockType, sourceType string) error {
	if sourceType == SourceTypeBase64 || (blockType == ContentBlockTypeDocument && sourceType == SourceTypeText) {
		return nil
	}
	if blockType == ContentBlockTypeImage {
		return &ValidationError{Message: "image block source.type must be base64"}
	}
	return &ValidationError{Message: "document block source.type must be base64 or text"}
}

type admittedBlock struct {
	data         []byte
	textBytes    int
	pdfPageCount *int32
}

func admitSourcedBlock(block ContentBlock) (admittedBlock, error) {
	if block.Type != ContentBlockTypeImage && block.Type != ContentBlockTypeDocument {
		return admittedBlock{}, &ValidationError{Message: "content block type must be text, image or document"}
	}
	source := block.Source
	if source == nil {
		return admittedBlock{}, &ValidationError{Message: block.Type + " block source is required"}
	}
	if block.Type == ContentBlockTypeImage {
		if source.Type != SourceTypeBase64 {
			return admittedBlock{}, &ValidationError{Message: "image block source.type must be base64"}
		}
		data, err := admitImage(source.MediaType, source.Data)
		return admittedBlock{data: data}, err
	}
	switch {
	case source.Type == SourceTypeBase64 && source.MediaType == MediaTypePDF:
		data, pages, err := admitPDF(source.Data)
		if err != nil {
			return admittedBlock{}, err
		}
		return admittedBlock{data: data, pdfPageCount: &pages}, nil
	case source.Type == SourceTypeText && source.MediaType == MediaTypePlainText:
		return admittedBlock{data: []byte(source.Data), textBytes: len(source.Data)}, nil
	default:
		return admittedBlock{}, &ValidationError{Message: "document block source must be base64 of application/pdf or text of text/plain"}
	}
}

var imageHeaderDecoders = map[string]func(io.Reader) (image.Config, error){
	"image/jpeg": jpeg.DecodeConfig,
	"image/png":  png.DecodeConfig,
	"image/gif":  gif.DecodeConfig,
	"image/webp": webp.DecodeConfig,
}

var imageDecoders = map[string]func(io.Reader) (image.Image, error){
	"image/jpeg": jpeg.Decode,
	"image/png":  png.Decode,
	"image/gif":  gif.Decode,
	"image/webp": webp.Decode,
}

func admitImage(mediaType, text string) ([]byte, error) {
	if !contains(imageMediaTypes, mediaType) {
		return nil, &ValidationError{Message: "image block source.media_type must be one of " + strings.Join(imageMediaTypes, ", ")}
	}
	if len(text) > ImageBase64ByteLimit {
		return nil, &ValidationError{Message: fmt.Sprintf("image block source.data is %d bytes of base64 text; the limit is %d bytes", len(text), ImageBase64ByteLimit)}
	}
	data, err := base64.StdEncoding.Strict().DecodeString(text)
	if err != nil {
		return nil, &ValidationError{Message: "image block source.data is not standard base64"}
	}
	config, err := imageHeaderDecoders[mediaType](bytes.NewReader(data))
	if err != nil {
		for _, other := range imageMediaTypes {
			if _, otherErr := imageHeaderDecoders[other](bytes.NewReader(data)); other != mediaType && otherErr == nil {
				return nil, &ValidationError{Message: fmt.Sprintf("image block source.data is %s, not %s", other, mediaType)}
			}
		}
		return nil, &ValidationError{Message: "image block source.data is not a readable image"}
	}
	if config.Width > ImageEdgePixelLimit || config.Height > ImageEdgePixelLimit {
		return nil, &ValidationError{Message: fmt.Sprintf("image is %dx%d pixels; each side is limited to %d pixels", config.Width, config.Height, ImageEdgePixelLimit)}
	}
	patches := ceilDiv(config.Width, ImagePatchEdgePixels) * ceilDiv(config.Height, ImagePatchEdgePixels)
	if patches > ImagePatchLimit {
		return nil, &ValidationError{Message: fmt.Sprintf("image covers %d patches of %dx%d pixels; the limit is %d patches", patches, ImagePatchEdgePixels, ImagePatchEdgePixels, ImagePatchLimit)}
	}
	if _, err := imageDecoders[mediaType](bytes.NewReader(data)); err != nil {
		return nil, &ValidationError{Message: "image block source.data is not a readable image"}
	}
	return data, nil
}

func admitPDF(text string) ([]byte, int32, error) {
	data, err := base64.StdEncoding.Strict().DecodeString(text)
	if err != nil {
		return nil, 0, &ValidationError{Message: "document block source.data is not standard base64"}
	}
	if len(data) > PDFByteLimit {
		return nil, 0, &ValidationError{Message: fmt.Sprintf("document is %d bytes; the limit of a PDF is %d bytes", len(data), PDFByteLimit)}
	}
	pages, err := pdfcount.Count(bytes.NewReader(data))
	if err != nil || pages < 0 || pages > math.MaxInt32 {
		return nil, 0, &ValidationError{Message: "document is not a readable PDF without encryption"}
	}
	return data, int32(pages), nil
}

func ceilDiv(value, divisor int) int { return (value + divisor - 1) / divisor }

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

type scriptImage struct {
	Type          string `json:"type"`
	AttachmentRef string `json:"attachment_ref"`
	SizeBytes     int64  `json:"size_bytes"`
	MimeType      string `json:"mimeType"`
}

type scriptDocument struct {
	Type          string `json:"type"`
	AttachmentRef string `json:"attachment_ref"`
	MimeType      string `json:"mimeType"`
}

func scriptContentOfCustomToolResult(payload json.RawMessage) (json.RawMessage, error) {
	var stored struct {
		CustomToolUseID string            `json:"custom_tool_use_id"`
		Content         []json.RawMessage `json:"content"`
		IsError         bool              `json:"is_error"`
	}
	if err := json.Unmarshal(payload, &stored); err != nil {
		return nil, err
	}
	content := make([]any, 0, len(stored.Content))
	for _, block := range stored.Content {
		var typed struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(block, &typed); err != nil {
			return nil, err
		}
		if typed.Type != ContentBlockTypeImage && typed.Type != ContentBlockTypeDocument {
			content = append(content, block)
			continue
		}
		var sourced struct {
			Type   string `json:"type"`
			Source *struct {
				Type         string `json:"type"`
				AttachmentID string `json:"attachment_id"`
				MediaType    string `json:"media_type"`
				SizeBytes    int64  `json:"size_bytes"`
			} `json:"source"`
		}
		if err := json.Unmarshal(block, &sourced); err != nil {
			return nil, err
		}
		if sourced.Source == nil || sourced.Source.Type != SourceTypeAttachment || sourced.Source.AttachmentID == "" {
			return nil, fmt.Errorf("sessionevent: a stored %s block holds no attachment", sourced.Type)
		}
		if sourced.Type == ContentBlockTypeImage {
			content = append(content, scriptImage{Type: sourced.Type, AttachmentRef: sourced.Source.AttachmentID, SizeBytes: sourced.Source.SizeBytes, MimeType: sourced.Source.MediaType})
			continue
		}
		content = append(content, scriptDocument{Type: sourced.Type, AttachmentRef: sourced.Source.AttachmentID, MimeType: sourced.Source.MediaType})
	}
	return json.Marshal(struct {
		CustomToolUseID string `json:"custom_tool_use_id"`
		Content         []any  `json:"content"`
		IsError         bool   `json:"is_error"`
	}{stored.CustomToolUseID, content, stored.IsError})
}

func storedContent(content []ContentBlock, attachments []preparedAttachment, references []imagestore.Reference) []ContentBlock {
	stored := append([]ContentBlock(nil), content...)
	for index, attachment := range attachments {
		reference := references[index]
		stored[attachment.block] = ContentBlock{Type: content[attachment.block].Type, Source: &ContentSource{
			Type: SourceTypeAttachment, AttachmentID: reference.AttachmentID, MediaType: reference.MediaType, SizeBytes: reference.SizeBytes,
		}}
	}
	return stored
}
