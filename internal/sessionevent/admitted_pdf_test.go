package sessionevent

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"testing"

	"github.com/pdfcpu/pdfcpu/pkg/filter"

	"github.com/tetral-ai/tetral/internal/imagestore/pdfcount"
	"github.com/tetral-ai/tetral/internal/testvector"
)

type streamFilter struct {
	name     string
	settings map[string]int
}

type storedAs []streamFilter

func (s storedAs) encoded(t *testing.T, data []byte) []byte {
	t.Helper()
	for index := len(s) - 1; index >= 0; index-- {
		encoder, err := filter.NewFilter(s[index].name, s[index].settings)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := encoder.Encode(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if data, err = io.ReadAll(reader); err != nil {
			t.Fatal(err)
		}
	}
	return data
}

func (s storedAs) entries() string {
	if len(s) == 0 {
		return ""
	}
	names, settings, stated := make([]string, 0, len(s)), make([]string, 0, len(s)), false
	for _, each := range s {
		names = append(names, "/"+each.name)
		keys := make([]string, 0, len(each.settings))
		for key := range each.settings {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		pairs := make([]string, 0, len(keys))
		for _, key := range keys {
			pairs = append(pairs, fmt.Sprintf("/%s %d", key, each.settings[key]))
		}
		if len(pairs) == 0 {
			settings = append(settings, "null")
			continue
		}
		stated = true
		settings = append(settings, "<< "+strings.Join(pairs, " ")+" >>")
	}
	if len(s) == 1 {
		if !stated {
			return " /Filter " + names[0]
		}
		return " /Filter " + names[0] + " /DecodeParms " + settings[0]
	}
	if !stated {
		return " /Filter [" + strings.Join(names, " ") + "]"
	}
	return " /Filter [" + strings.Join(names, " ") + "] /DecodeParms [" + strings.Join(settings, " ") + "]"
}

const (
	tableRowBytes      = 6
	tiffPredictor      = 2
	pngUpOnEveryRow    = 12
	pngFilterOfEachRow = 15
)

func (s storedAs) tableRows(rows [][tableRowBytes]byte) []byte {
	settings := map[string]int{}
	if len(s) > 0 {
		settings = s[len(s)-1].settings
	}
	pixel := max(settings["Colors"], 1)
	var data []byte
	for index, row := range rows {
		kind := -1
		switch settings["Predictor"] {
		case pngUpOnEveryRow:
			kind = 2
		case pngFilterOfEachRow:
			kind = [...]int{2, 3, 1, 4, 0}[index%5]
		}
		if kind >= 0 {
			data = append(data, byte(kind))
		}
		for column, value := range row {
			var left, up, corner byte
			if column >= pixel {
				left = row[column-pixel]
			}
			if index > 0 {
				up = rows[index-1][column]
				if column >= pixel {
					corner = rows[index-1][column-pixel]
				}
			}
			switch {
			case settings["Predictor"] == tiffPredictor, kind == 1:
				value -= left
			case kind == 2:
				value -= up
			case kind == 3:
				value -= byte((int(left) + int(up)) / 2)
			case kind == 4:
				value -= paeth(left, up, corner)
			}
			data = append(data, value)
		}
	}
	return data
}

func paeth(left, up, corner byte) byte {
	estimate := int(left) + int(up) - int(corner)
	distance := func(to byte) int { return max(estimate-int(to), int(to)-estimate) }
	switch {
	case distance(left) <= distance(up) && distance(left) <= distance(corner):
		return left
	case distance(up) <= distance(corner):
		return up
	}
	return corner
}

func atOffset(offset int) [tableRowBytes]byte {
	return [tableRowBytes]byte{0, 1, byte(offset >> 8), byte(offset), 0, 0}
}

func packedIn(stream, index int) [tableRowBytes]byte {
	return [tableRowBytes]byte{0, 2, byte(stream >> 8), byte(stream), byte(index >> 8), byte(index)}
}

type packedObject struct {
	number int
	text   string
}

func objectStream(t *testing.T, number int, objects []packedObject, stored storedAs, length string) (head string, data []byte) {
	t.Helper()
	var index, body strings.Builder
	for _, object := range objects {
		fmt.Fprintf(&index, "%d %d ", object.number, body.Len())
		body.WriteString(object.text + " ")
	}
	data = stored.encoded(t, []byte(index.String()+body.String()))
	if length == "" {
		length = fmt.Sprint(len(data))
	}
	return fmt.Sprintf("%d 0 obj\n<< /Type /ObjStm /N %d /First %d /Length %s%s >>\nstream\n", number, len(objects), index.Len(), length, stored.entries()), data
}

const pageObject = "<< /Type /Page /Parent 3 0 R /MediaBox [0 0 9 9] >>"

func pageTree(pages []int) string {
	kids := make([]string, 0, len(pages))
	for _, page := range pages {
		kids = append(kids, fmt.Sprintf("%d 0 R", page))
	}
	return fmt.Sprintf("<< /Type /Pages /Count %d /Kids [%s] >>", len(pages), strings.Join(kids, " "))
}

type lengthPlace int

const (
	lengthInTheDictionary lengthPlace = iota
	lengthInAnObjectOfItsOwn
)

type builtPDF struct {
	file    bytes.Buffer
	tableAt int
	objects int
	pages   []int
}

type pdfLayout struct {
	pages          int
	catalog        string
	objects, table storedAs
	length         lengthPlace
}

const plainCatalog = "<< /Type /Catalog /Pages 3 0 R >>"

func pdfStoredInStreams(t *testing.T, layout pdfLayout) *builtPDF {
	t.Helper()
	pages, objects, table, length := layout.pages, layout.objects, layout.table, layout.length
	built := &builtPDF{}
	for page := range pages {
		built.pages = append(built.pages, 4+page)
	}
	packed := []packedObject{{2, layout.catalog}, {3, pageTree(built.pages)}}
	for _, page := range built.pages {
		packed = append(packed, packedObject{page, pageObject})
	}
	next := 4 + pages
	lengthObject, stated := 0, ""
	if length == lengthInAnObjectOfItsOwn {
		lengthObject, next = next, next+1
		stated = fmt.Sprintf("%d 0 R", lengthObject)
	}
	tableObject := next
	rows := make([][tableRowBytes]byte, tableObject+1)
	rows[0] = [tableRowBytes]byte{0, 0, 0, 0, 255, 255}
	for index, object := range packed {
		rows[object.number] = packedIn(1, index)
	}
	built.file.WriteString("%PDF-1.5\n")
	rows[1] = atOffset(built.file.Len())
	head, data := objectStream(t, 1, packed, objects, stated)
	built.file.WriteString(head)
	built.file.Write(data)
	built.file.WriteString("\nendstream\nendobj\n")
	if lengthObject != 0 {
		rows[lengthObject] = atOffset(built.file.Len())
		fmt.Fprintf(&built.file, "%d 0 obj\n%d\nendobj\n", lengthObject, len(data))
	}
	built.tableAt, built.objects = built.file.Len(), tableObject+1
	rows[tableObject] = atOffset(built.tableAt)
	stream := table.encoded(t, table.tableRows(rows))
	fmt.Fprintf(&built.file, "%d 0 obj\n<< /Type /XRef /Size %d /W [2 2 2] /Root 2 0 R /Length %d%s >>\nstream\n", tableObject, built.objects, len(stream), table.entries())
	built.file.Write(stream)
	fmt.Fprintf(&built.file, "\nendstream\nendobj\nstartxref\n%d\n%%%%EOF\n", built.tableAt)
	return built
}

func (b *builtPDF) withAPageAddedInALaterSection(t *testing.T, stored storedAs) *builtPDF {
	t.Helper()
	pack, page, tableObject := b.objects, b.objects+1, b.objects+2
	b.pages = append(b.pages, page)
	packAt := b.file.Len()
	head, data := objectStream(t, pack, []packedObject{{3, pageTree(b.pages)}, {page, pageObject}}, stored, "")
	b.file.WriteString(head)
	b.file.Write(data)
	b.file.WriteString("\nendstream\nendobj\n")
	earlier := b.tableAt
	b.tableAt, b.objects = b.file.Len(), tableObject+1
	rows := [][tableRowBytes]byte{packedIn(pack, 0), atOffset(packAt), packedIn(pack, 1), atOffset(b.tableAt)}
	stream := stored.encoded(t, stored.tableRows(rows))
	fmt.Fprintf(&b.file, "%d 0 obj\n<< /Type /XRef /Size %d /Index [3 1 %d 3] /W [2 2 2] /Root 2 0 R /Prev %d /Length %d%s >>\nstream\n", tableObject, b.objects, pack, earlier, len(stream), stored.entries())
	b.file.Write(stream)
	fmt.Fprintf(&b.file, "\nendstream\nendobj\nstartxref\n%d\n%%%%EOF\n", b.tableAt)
	return b
}

func TestAPDFOfSixtyPagesIsAdmittedAndCountedHoweverItsCrossReferenceAndObjectStreamsAreStored(t *testing.T) {
	const pages = 60
	one := func(name string, settings map[string]int) storedAs { return storedAs{{name: name, settings: settings}} }
	rowsOfSixBytes := map[string]int{"Predictor": pngUpOnEveryRow, "Columns": tableRowBytes}
	pixelsOfTwoBytes := func(predictor int) map[string]int {
		return map[string]int{"Predictor": predictor, "Colors": 2, "Columns": tableRowBytes / 2}
	}
	flate, lateChange := one(filter.Flate, nil), map[string]int{"EarlyChange": 0}
	stored := func(objects, table storedAs) pdfLayout {
		return pdfLayout{pages: pages, catalog: plainCatalog, objects: objects, table: table}
	}
	lengthApart := stored(nil, one(filter.Flate, rowsOfSixBytes))
	lengthApart.catalog, lengthApart.length = "<< /Type /Catalog /Lang (endstream) /Pages 3 0 R >>", lengthInAnObjectOfItsOwn
	onePageFewer := stored(flate, flate)
	onePageFewer.pages = pages - 1
	documents := []struct {
		name string
		pdf  *builtPDF
	}{
		{"unfiltered", pdfStoredInStreams(t, stored(nil, nil))},
		{"flate", pdfStoredInStreams(t, stored(flate, one(filter.Flate, rowsOfSixBytes)))},
		{"flate-with-a-filter-of-each-row", pdfStoredInStreams(t, stored(flate, one(filter.Flate, pixelsOfTwoBytes(pngFilterOfEachRow))))},
		{"flate-with-the-tiff-predictor", pdfStoredInStreams(t, stored(flate, one(filter.Flate, pixelsOfTwoBytes(tiffPredictor))))},
		{"ascii-hex", pdfStoredInStreams(t, stored(one(filter.ASCIIHex, nil), one(filter.ASCIIHex, nil)))},
		{"ascii-85", pdfStoredInStreams(t, stored(one(filter.ASCII85, nil), one(filter.ASCII85, nil)))},
		{"run-length", pdfStoredInStreams(t, stored(one(filter.RunLength, nil), one(filter.RunLength, nil)))},
		{"lzw", pdfStoredInStreams(t, stored(one(filter.LZW, nil), one(filter.LZW, nil)))},
		{"lzw-without-early-change", pdfStoredInStreams(t, stored(one(filter.LZW, lateChange), one(filter.LZW, lateChange)))},
		{"ascii-hex-over-flate", pdfStoredInStreams(t, stored(
			storedAs{{name: filter.ASCIIHex}, {name: filter.Flate}},
			storedAs{{name: filter.ASCIIHex}, {name: filter.Flate, settings: rowsOfSixBytes}}))},
		{"ascii-85-over-lzw", pdfStoredInStreams(t, stored(
			storedAs{{name: filter.ASCII85}, {name: filter.LZW, settings: lateChange}},
			storedAs{{name: filter.ASCII85}, {name: filter.LZW, settings: lateChange}}))},
		{"length-in-an-object-of-its-own", pdfStoredInStreams(t, lengthApart)},
		{"page-added-in-a-later-section", pdfStoredInStreams(t, onePageFewer).withAPageAddedInALaterSection(t, flate)},
	}
	for _, document := range documents {
		t.Run(document.name, func(t *testing.T) {
			admitted, err := admitPDF(base64.StdEncoding.EncodeToString(document.pdf.file.Bytes()))
			if err != nil {
				t.Fatalf("the PDF is not admitted: %v", err)
			}
			counted, err := pdfcount.Count(bytes.NewReader(admitted))
			if err != nil || counted != pages {
				t.Fatalf("the admitted PDF counts %d pages, %v; want %d", counted, err, pages)
			}
			vector, err := json.Marshal(struct {
				Pages int64  `json:"pages"`
				PDF   string `json:"pdf_base64"`
			}{counted, base64.StdEncoding.EncodeToString(admitted)})
			if err != nil {
				t.Fatal(err)
			}
			testvector.PinJSON(t, "testdata/admitted-pdfs/"+document.name+".json", vector)
		})
	}
}
