package integration

import (
	"bytes"
	"compress/zlib"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/pdfcpu/pdfcpu/pkg/api"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/color"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/model"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/types"
)

type streamStorage struct {
	entries string
	stored  func([]byte) []byte
}

func deflated(data []byte) []byte {
	var packed bytes.Buffer
	writer := zlib.NewWriter(&packed)
	_, _ = writer.Write(data)
	_ = writer.Close()
	return packed.Bytes()
}

var (
	deflatedOnly = streamStorage{entries: "/Filter /FlateDecode", stored: deflated}

	deflatedWithAPredictorOfFourBitsAndTwoComponents = streamStorage{
		entries: "/Filter /FlateDecode /DecodeParms << /Predictor 2 /BitsPerComponent 4 /Colors 2 /Columns 1 >>",
		stored:  deflated,
	}

	hexOverDeflated = streamStorage{
		entries: "/Filter [/ASCIIHexDecode /FlateDecode]",
		stored:  func(data []byte) []byte { return []byte(hex.EncodeToString(deflated(data)) + ">") },
	}
)

func sixtyPagesInStreams(storage streamStorage) []byte {
	const pages = 60
	kids := make([]string, 0, pages)
	for page := range pages {
		kids = append(kids, strconv.Itoa(4+page)+" 0 R")
	}
	held := []string{"<< /Type /Catalog /Pages 3 0 R >>", "<< /Type /Pages /Kids [" + strings.Join(kids, " ") + "] /Count " + strconv.Itoa(pages) + " >>"}
	for range pages {
		held = append(held, "<< /Type /Page /Parent 3 0 R /MediaBox [0 0 612 792] >>")
	}
	var index, objects strings.Builder
	for at, object := range held {
		fmt.Fprintf(&index, "%d %d ", 2+at, objects.Len())
		objects.WriteString(object + " ")
	}

	var file bytes.Buffer
	file.WriteString("%PDF-1.5\n")
	stream := func(number int, dictionary string, data []byte) {
		kept := storage.stored(data)
		fmt.Fprintf(&file, "%d 0 obj\n<< %s /Length %d %s >>\nstream\n", number, dictionary, len(kept), storage.entries)
		file.Write(kept)
		file.WriteString("\nendstream\nendobj\n")
	}
	objectsAt := file.Len()
	stream(1, fmt.Sprintf("/Type /ObjStm /N %d /First %d", len(held), index.Len()), []byte(index.String()+objects.String()))
	table, tableAt := 2+len(held), file.Len()
	rows := []byte{0, 0, 0, 0xff, 0xff, 1, byte(objectsAt >> 8), byte(objectsAt), 0, 0}
	for at := range held {
		rows = append(rows, 2, 0, 1, 0, byte(at))
	}
	rows = append(rows, 1, byte(tableAt>>8), byte(tableAt), 0, 0)
	stream(table, fmt.Sprintf("/Type /XRef /Size %d /W [1 2 2] /Root 2 0 R", table+1), rows)
	fmt.Fprintf(&file, "startxref\n%d\n%%%%EOF\n", tableAt)
	return file.Bytes()
}

func sixtyPagesSavedInSections(t *testing.T, sections int) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "saved-in-sections.pdf")
	if err := os.WriteFile(path, sixtyPagesInStreams(deflatedOnly), 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0o600) //nolint:gosec
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	configuration := model.NewDefaultConfiguration()
	configuration.Offline = true
	for save := 1; save < sections; save++ {
		if _, err := file.Seek(0, 0); err != nil {
			t.Fatal(err)
		}
		note := "a note of save " + strconv.Itoa(save)
		annotation := model.NewTextAnnotation(*types.NewRectangle(0, 0, 4, 4), 0, note, note, "", 0, &color.Gray, "a reader", nil, nil, "", "", 0, 0, 1, false, "Comment")
		if err := api.AddAnnotationsAsIncrement(file, []string{strconv.Itoa(1 + (save-1)%60)}, annotation, configuration); err != nil {
			t.Fatalf("save %d: %v", save, err)
		}
	}
	saved, err := os.ReadFile(path) //nolint:gosec
	if err != nil {
		t.Fatal(err)
	}
	if written := bytes.Count(saved, []byte("startxref")); written != sections {
		t.Fatalf("the PDF saved %d times holds %d sections", sections, written)
	}
	return saved
}
