package protocol

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

type kind uint8

const (
	kindNull kind = iota
	kindBool
	kindNumber
	kindString
	kindArray
	kindObject
)

func (k kind) String() string {
	return [...]string{"null", "boolean", "number", "string", "array", "object"}[k]
}

type value struct {
	kind    kind
	boolean bool
	text    string
	size    int
	items   []*value
	members []member
}

type member struct {
	key     string
	keySize int
	value   *value
}

func (v *value) get(key string) (*value, bool) {
	for _, m := range v.members {
		if m.key == key {
			return m.value, true
		}
	}
	return nil, false
}

const maxNesting = 127

const MaxReportJSONValues = 524288

func parse(data []byte) (*value, error) {
	return parseWithin(data, math.MaxInt)
}

func parseWithin(data []byte, maxValues int) (*value, error) {
	return parseIn(data, maxValues, 0)
}

func parseIn(data []byte, maxValues, outer int) (*value, error) {
	p := parser{data: data, maxValues: maxValues}
	p.space()
	v, err := p.value(outer)
	if err != nil {
		return nil, err
	}
	p.space()
	if p.pos != len(p.data) {
		return nil, invalid("", "data after the JSON value")
	}
	return v, nil
}

type parser struct {
	data              []byte
	pos               int
	path              []string
	values, maxValues int
}

func (p *parser) space() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *parser) value(depth int) (*value, error) {
	if p.pos >= len(p.data) {
		return nil, p.invalid("unexpected end of JSON")
	}
	c := p.data[p.pos]
	if strings.IndexByte(`{["-0123456789tfn`, c) >= 0 {
		if p.values == p.maxValues {
			return nil, tooManyValues()
		}
		p.values++
	}
	switch {
	case c == '{':
		return p.object(depth + 1)
	case c == '[':
		return p.array(depth + 1)
	case c == '"':
		start := p.pos
		text, err := p.string()
		if err != nil {
			return nil, err
		}
		return &value{kind: kindString, text: text, size: p.pos - start}, nil
	case c == '-' || ('0' <= c && c <= '9'):
		return p.number()
	case p.literal("true"):
		return &value{kind: kindBool, boolean: true}, nil
	case p.literal("false"):
		return &value{kind: kindBool}, nil
	case p.literal("null"):
		return &value{kind: kindNull}, nil
	default:
		return nil, p.invalid("invalid JSON token")
	}
}

func (p *parser) literal(word string) bool {
	if !strings.HasPrefix(string(p.data[p.pos:min(len(p.data), p.pos+len(word))]), word) {
		return false
	}
	p.pos += len(word)
	return true
}

func (p *parser) object(depth int) (*value, error) {
	if depth > maxNesting {
		return nil, p.invalid("JSON nested too deeply")
	}
	p.pos++
	v := &value{kind: kindObject}
	var keys map[string]struct{}
	p.space()
	if p.pos < len(p.data) && p.data[p.pos] == '}' {
		p.pos++
		return v, nil
	}
	for {
		p.space()
		if p.pos >= len(p.data) || p.data[p.pos] != '"' {
			return nil, p.invalid("expected an object key")
		}
		keyStart := p.pos
		key, err := p.string()
		if err != nil {
			return nil, err
		}
		keySize := p.pos - keyStart
		p.path = append(p.path, key)
		if keys == nil {
			keys = make(map[string]struct{})
		}
		if _, ok := keys[key]; ok {
			return nil, p.invalid("duplicate object key")
		}
		keys[key] = struct{}{}
		p.space()
		if p.pos >= len(p.data) || p.data[p.pos] != ':' {
			return nil, p.invalid("expected ':' after an object key")
		}
		p.pos++
		p.space()
		item, err := p.value(depth)
		p.path = p.path[:len(p.path)-1]
		if err != nil {
			return nil, err
		}
		v.members = append(v.members, member{key: key, keySize: keySize, value: item})
		p.space()
		if p.pos < len(p.data) && p.data[p.pos] == ',' {
			p.pos++
			continue
		}
		if p.pos < len(p.data) && p.data[p.pos] == '}' {
			p.pos++
			return v, nil
		}
		return nil, p.invalid("expected ',' or '}' in an object")
	}
}

func (p *parser) array(depth int) (*value, error) {
	if depth > maxNesting {
		return nil, p.invalid("JSON nested too deeply")
	}
	p.pos++
	v := &value{kind: kindArray}
	p.space()
	if p.pos < len(p.data) && p.data[p.pos] == ']' {
		p.pos++
		return v, nil
	}
	for {
		p.space()
		p.path = append(p.path, strconv.Itoa(len(v.items)))
		item, err := p.value(depth)
		p.path = p.path[:len(p.path)-1]
		if err != nil {
			return nil, err
		}
		v.items = append(v.items, item)
		p.space()
		if p.pos < len(p.data) && p.data[p.pos] == ',' {
			p.pos++
			continue
		}
		if p.pos < len(p.data) && p.data[p.pos] == ']' {
			p.pos++
			return v, nil
		}
		return nil, p.invalid("expected ',' or ']' in an array")
	}
}

func (p *parser) string() (string, error) {
	p.pos++
	var out []byte
	start := p.pos
	for {
		if p.pos >= len(p.data) {
			return "", p.invalid("unterminated string")
		}
		c := p.data[p.pos]
		switch {
		case c == '"':
			out = append(out, p.data[start:p.pos]...)
			p.pos++
			return string(out), nil
		case c == '\\':
			out = append(out, p.data[start:p.pos]...)
			r, err := p.escape()
			if err != nil {
				return "", err
			}
			out = utf8.AppendRune(out, r)
			start = p.pos
		case c < 0x20:
			return "", p.invalid("unescaped control character in a string")
		case c < utf8.RuneSelf:
			p.pos++
		default:
			r, size := utf8.DecodeRune(p.data[p.pos:])
			if r == utf8.RuneError && size == 1 {
				return "", p.invalid("invalid UTF-8")
			}
			p.pos += size
		}
	}
}

func (p *parser) escape() (rune, error) {
	if p.pos+1 >= len(p.data) {
		return 0, p.invalid("unterminated string")
	}
	c := p.data[p.pos+1]
	p.pos += 2
	switch c {
	case '"', '\\', '/':
		return rune(c), nil
	case 'b':
		return '\b', nil
	case 'f':
		return '\f', nil
	case 'n':
		return '\n', nil
	case 'r':
		return '\r', nil
	case 't':
		return '\t', nil
	case 'u':
	default:
		return 0, p.invalid("invalid escape in a string")
	}
	r, ok := p.hex4()
	if !ok {
		return 0, p.invalid("invalid \\u escape in a string")
	}
	if !utf16.IsSurrogate(r) {
		return r, nil
	}
	if r < 0xdc00 && p.pos+1 < len(p.data) && p.data[p.pos] == '\\' && p.data[p.pos+1] == 'u' {
		p.pos += 2
		low, ok := p.hex4()
		if ok {
			if pair := utf16.DecodeRune(r, low); pair != utf8.RuneError {
				return pair, nil
			}
		}
	}
	return 0, p.invalid("lone surrogate escape in a string")
}

func (p *parser) hex4() (rune, bool) {
	if p.pos+4 > len(p.data) {
		return 0, false
	}
	n, err := strconv.ParseUint(string(p.data[p.pos:p.pos+4]), 16, 32)
	if err != nil {
		return 0, false
	}
	p.pos += 4
	return rune(n), true
}

func (p *parser) number() (*value, error) {
	start := p.pos
	if p.data[p.pos] == '-' {
		p.pos++
	}
	switch {
	case p.pos < len(p.data) && p.data[p.pos] == '0':
		p.pos++
	case p.digits() == 0:
		return nil, p.invalid("invalid number")
	}
	if p.pos < len(p.data) && p.data[p.pos] == '.' {
		p.pos++
		if p.digits() == 0 {
			return nil, p.invalid("invalid number")
		}
	}
	if p.pos < len(p.data) && (p.data[p.pos] == 'e' || p.data[p.pos] == 'E') {
		p.pos++
		if p.pos < len(p.data) && (p.data[p.pos] == '+' || p.data[p.pos] == '-') {
			p.pos++
		}
		if p.digits() == 0 {
			return nil, p.invalid("invalid number")
		}
	}
	text := string(p.data[start:p.pos])
	if strings.ContainsAny(text, ".eE") {
		if f, _ := strconv.ParseFloat(text, 64); math.IsInf(f, 0) {
			return nil, p.invalid("number beyond the float64 range")
		}
	} else if _, err := strconv.ParseInt(text, 10, 64); err != nil {
		return nil, p.invalid("integer outside the signed 64-bit range")
	}
	return &value{kind: kindNumber, text: text}, nil
}

func (p *parser) digits() int {
	start := p.pos
	for p.pos < len(p.data) && '0' <= p.data[p.pos] && p.data[p.pos] <= '9' {
		p.pos++
	}
	return p.pos - start
}

func (p *parser) invalid(reason string) *DecodeError {
	var ptr strings.Builder
	for _, token := range p.path {
		ptr.WriteByte('/')
		token = strings.ReplaceAll(token, "~", "~0")
		ptr.WriteString(strings.ReplaceAll(token, "/", "~1"))
	}
	return invalid(ptr.String(), reason)
}

func pointer(ptr, token string) string {
	token = strings.ReplaceAll(token, "~", "~0")
	return ptr + "/" + strings.ReplaceAll(token, "/", "~1")
}

func compactSize(v *value) int {
	switch v.kind {
	case kindNull:
		return 4
	case kindBool:
		if v.boolean {
			return 4
		}
		return 5
	case kindNumber:
		return len(v.text)
	case kindString:
		return writtenSize(v.size, v.text)
	case kindArray:
		n := 2 + max(0, len(v.items)-1)
		for _, item := range v.items {
			n += compactSize(item)
		}
		return n
	default:
		n := 2 + max(0, len(v.members)-1)
		for _, m := range v.members {
			n += writtenSize(m.keySize, m.key) + 1 + compactSize(m.value)
		}
		return n
	}
}

func writtenSize(size int, text string) int {
	if size > 0 {
		return size
	}
	return stringSize(text)
}

func stringSize(s string) int {
	n := 2
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t':
			n += 2
		case c < 0x20:
			n += 6
		default:
			n++
		}
	}
	return n
}

type decoder struct {
	err           error
	unreadable    map[*value]string
	unreadableErr error
}

func (d *decoder) failed() bool { return d.err != nil }

func (d *decoder) fail(ptr, format string, args ...any) {
	if d.err == nil {
		d.err = invalid(ptr, fmt.Sprintf(format, args...))
	}
}

type decodeFunc[T any] func(d *decoder, ptr string, v *value) T

type object struct {
	d    *decoder
	ptr  string
	v    *value
	used []bool
}

func (d *decoder) object(ptr string, v *value) *object {
	o := &object{d: d, ptr: ptr}
	if d.failed() {
		return o
	}
	if v.kind != kindObject {
		d.fail(ptr, "expected an object, got %s", v.kind)
		return o
	}
	o.v = v
	o.used = make([]bool, len(v.members))
	return o
}

func (o *object) member(name string) (*value, string) {
	if o.v == nil {
		return nil, ""
	}
	for i, m := range o.v.members {
		if m.key != name {
			continue
		}
		if reason, ok := o.d.unreadable[m.value]; ok {
			if o.d.unreadableErr == nil {
				o.d.unreadableErr = invalid(pointer(o.ptr, name), reason)
			}
			o.d.fail(pointer(o.ptr, name), "%s", reason)
			return nil, ""
		}
		if o.d.failed() {
			return nil, ""
		}
		o.used[i] = true
		return m.value, pointer(o.ptr, name)
	}
	return nil, ""
}

func (o *object) has(name string) bool {
	if o.d.failed() {
		return false
	}
	_, ok := o.v.get(name)
	return ok
}

func (o *object) absent(names ...string) {
	for _, name := range names {
		if _, ptr := o.member(name); ptr != "" {
			o.d.fail(ptr, "member %q is not allowed here", name)
		}
	}
}

func (o *object) open() {}

func (o *object) closed() {
	if o.d.failed() {
		return
	}
	for i, m := range o.v.members {
		if !o.used[i] {
			o.d.fail(pointer(o.ptr, m.key), "unknown member %q", m.key)
			return
		}
	}
}

func required[T any](o *object, name string, f decodeFunc[T]) T {
	var zero T
	v, ptr := o.member(name)
	if o.d.failed() {
		return zero
	}
	if v == nil {
		o.d.fail(o.ptr, "missing required member %q", name)
		return zero
	}
	return f(o.d, ptr, v)
}

func optional[T any](o *object, name string, f decodeFunc[T]) Optional[T] {
	v, ptr := o.member(name)
	if v == nil {
		return Optional[T]{}
	}
	return Optional[T]{Value: f(o.d, ptr, v), Set: true}
}

func nullable[T any](o *object, name string, f decodeFunc[T]) Nullable[T] {
	v, ptr := o.member(name)
	switch {
	case v == nil:
		return Nullable[T]{}
	case v.kind == kindNull:
		return Nullable[T]{Null: true}
	default:
		return Nullable[T]{Value: f(o.d, ptr, v), Present: true}
	}
}

func requiredNullable[T any](o *object, name string, f decodeFunc[T]) Nullable[T] {
	if !o.d.failed() && !o.has(name) {
		o.d.fail(o.ptr, "missing required member %q", name)
	}
	return nullable(o, name, f)
}

func anyString(d *decoder, ptr string, v *value) string {
	if d.failed() {
		return ""
	}
	if v.kind != kindString {
		d.fail(ptr, "expected a string, got %s", v.kind)
		return ""
	}
	return v.text
}

type stringCheck func(string) string

func stringWith(checks ...stringCheck) decodeFunc[string] {
	return func(d *decoder, ptr string, v *value) string {
		s := anyString(d, ptr, v)
		for _, check := range checks {
			if d.failed() {
				break
			}
			if reason := check(s); reason != "" {
				d.fail(ptr, "%s", reason)
			}
		}
		return s
	}
}

func minLength(n int) stringCheck {
	return func(s string) string {
		if utf8.RuneCountInString(s) < n {
			return fmt.Sprintf("shorter than %d characters", n)
		}
		return ""
	}
}

func maxLength(n int) stringCheck {
	return func(s string) string {
		if utf8.RuneCountInString(s) > n {
			return fmt.Sprintf("longer than %d characters", n)
		}
		return ""
	}
}

func noNUL(s string) string {
	if strings.ContainsRune(s, 0) {
		return "contains U+0000"
	}
	return ""
}

var identity = stringWith(minLength(1), noNUL)

func absolutePath(s string) string {
	if !strings.HasPrefix(s, "/") {
		return "not an absolute path"
	}
	return noNUL(s)
}

func lowerHex(n int) stringCheck {
	return func(s string) string {
		if len(s) != n || strings.Trim(s, "0123456789abcdef") != "" {
			return fmt.Sprintf("not %d lowercase hexadecimal digits", n)
		}
		return ""
	}
}

var sha256Hex = stringWith(lowerHex(64))

func isECMASpace(r rune) bool {
	switch r {
	case '\t', '\n', '\v', '\f', '\r', ' ', 0xa0, 0x1680, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff:
		return true
	}
	return 0x2000 <= r && r <= 0x200a
}

func enum(values ...string) decodeFunc[string] {
	return func(d *decoder, ptr string, v *value) string {
		s := anyString(d, ptr, v)
		if d.failed() || slices.Contains(values, s) {
			return s
		}
		d.fail(ptr, "%q is not one of %q", s, values)
		return s
	}
}

func checkEnum(d *decoder, ptr, s string, values ...string) {
	if !d.failed() && !slices.Contains(values, s) {
		d.fail(ptr, "%q is not one of %q", s, values)
	}
}

func constString(want string) decodeFunc[string] { return enum(want) }

func boolean(d *decoder, ptr string, v *value) bool {
	if d.failed() {
		return false
	}
	if v.kind != kindBool {
		d.fail(ptr, "expected a boolean, got %s", v.kind)
		return false
	}
	return v.boolean
}

func constBool(want bool) decodeFunc[bool] {
	return func(d *decoder, ptr string, v *value) bool {
		b := boolean(d, ptr, v)
		if !d.failed() && b != want {
			d.fail(ptr, "expected %t", want)
		}
		return b
	}
}

func integerText(d *decoder, ptr string, v *value) int64 {
	if d.failed() {
		return 0
	}
	if v.kind != kindNumber {
		d.fail(ptr, "expected an integer, got %s", v.kind)
		return 0
	}
	if strings.ContainsAny(v.text, ".eE") {
		d.fail(ptr, "expected an integer, got %s", v.text)
		return 0
	}
	n, err := strconv.ParseInt(v.text, 10, 64)
	if err != nil {
		d.fail(ptr, "integer %s is outside the signed 64-bit range", v.text)
		return 0
	}
	return n
}

func integer(minimum, maximum int64) decodeFunc[int64] {
	return func(d *decoder, ptr string, v *value) int64 {
		n := integerText(d, ptr, v)
		if !d.failed() && (n < minimum || n > maximum) {
			d.fail(ptr, "integer %d is outside %d to %d", n, minimum, maximum)
		}
		return n
	}
}

var (
	anyInteger      = integer(math.MinInt64, math.MaxInt64)
	nonNegative     = integer(0, math.MaxInt64)
	positiveInteger = integer(1, math.MaxInt64)
)

func constInteger(want int64) decodeFunc[int64] { return integer(want, want) }

func arrayOf[T any](f decodeFunc[T], minItems, maxItems int) decodeFunc[[]T] {
	return func(d *decoder, ptr string, v *value) []T {
		if d.failed() {
			return nil
		}
		if v.kind != kindArray {
			d.fail(ptr, "expected an array, got %s", v.kind)
			return nil
		}
		if len(v.items) < minItems {
			d.fail(ptr, "fewer than %d items", minItems)
			return nil
		}
		if maxItems >= 0 && len(v.items) > maxItems {
			d.fail(ptr, "more than %d items", maxItems)
			return nil
		}
		items := make([]T, 0, len(v.items))
		for i, item := range v.items {
			items = append(items, f(d, pointer(ptr, strconv.Itoa(i)), item))
		}
		return items
	}
}

func uniqueStrings(f decodeFunc[[]string]) decodeFunc[[]string] {
	return func(d *decoder, ptr string, v *value) []string {
		items := f(d, ptr, v)
		seen := make(map[string]bool, len(items))
		for i, item := range items {
			if seen[item] {
				d.fail(pointer(ptr, strconv.Itoa(i)), "%q appears twice", item)
				break
			}
			seen[item] = true
		}
		return items
	}
}

func rawObject(d *decoder, ptr string, v *value) RawObject {
	if d.failed() {
		return nil
	}
	if v.kind != kindObject {
		d.fail(ptr, "expected an object, got %s", v.kind)
		return nil
	}
	return RawObject(appendValue(nil, v))
}

func stringMap(d *decoder, ptr string, v *value) map[string]string {
	o := d.object(ptr, v)
	if d.failed() {
		return nil
	}
	m := make(map[string]string, len(v.members))
	for _, member := range v.members {
		m[member.key] = required(o, member.key, anyString)
	}
	return m
}

func decodeJSON[T any](data []byte, f decodeFunc[T]) (T, *value, error) {
	return decodeJSONWithin(data, math.MaxInt, f)
}

func decodeJSONWithin[T any](data []byte, maxValues int, f decodeFunc[T]) (T, *value, error) {
	return decodeJSONIn(data, maxValues, 0, f)
}

func decodeJSONIn[T any](data []byte, maxValues, outer int, f decodeFunc[T]) (T, *value, error) {
	var zero T
	v, err := parseIn(data, maxValues, outer)
	if err != nil {
		return zero, nil, err
	}
	d := &decoder{}
	out := f(d, "", v)
	if d.err != nil {
		return zero, nil, d.err
	}
	return out, v, nil
}

func checkBodySize(v *value, limit int, reason string) error {
	if compactSize(v) > limit {
		return tooLarge("", reason)
	}
	return nil
}

func decodeChecked[T any](data []byte, f decodeFunc[T], check func(T, *value) error) (T, error) {
	return decodeCheckedWithin(data, math.MaxInt, f, check)
}

func decodeReport[T any](data []byte, f decodeFunc[T], check func(T, *value) error) (T, error) {
	return decodeCheckedWithin(data, MaxReportJSONValues, f, check)
}

func decodeCheckedWithin[T any](data []byte, maxValues int, f decodeFunc[T], check func(T, *value) error) (T, error) {
	out, v, err := decodeJSONWithin(data, maxValues, f)
	if err == nil && check != nil {
		err = check(out, v)
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

func bodySizeCheck[T any](limit int, reason string) func(T, *value) error {
	return func(_ T, v *value) error { return checkBodySize(v, limit, reason) }
}

func messageSizeCheck[T any](limit int, reason string) func(T, *value) error {
	return func(_ T, v *value) error {
		if compactSize(v) > limit {
			return invalid("", reason)
		}
		return nil
	}
}

func integerTokens[T any](check func(T, *value) error, names ...string) func(T, *value) error {
	return func(out T, v *value) error {
		for _, name := range names {
			if m, ok := v.get(name); ok && (m.kind != kindNumber || strings.ContainsAny(m.text, ".eE")) {
				return invalid(pointer("", name), "not an integer token")
			}
		}
		if check == nil {
			return nil
		}
		return check(out, v)
	}
}

func decodeParameters[T any](params map[string][]string, f decodeFunc[T]) (T, error) {
	var zero T
	names := make([]string, 0, len(params))
	for name := range params {
		names = append(names, name)
	}
	slices.Sort(names)
	v := &value{kind: kindObject}
	d := &decoder{unreadable: map[*value]string{}}
	for _, name := range names {
		values := params[name]
		if len(values) == 0 {
			continue
		}
		item := &value{kind: kindString, text: values[0]}
		if len(values) > 1 {
			d.unreadable[item] = "given more than once"
		} else if !utf8.ValidString(values[0]) {
			d.unreadable[item] = "invalid UTF-8"
		}
		v.members = append(v.members, member{key: name, value: item})
	}
	out := f(d, "", v)
	if d.unreadableErr != nil {
		return zero, d.unreadableErr
	}
	if d.err != nil {
		return zero, d.err
	}
	return out, nil
}

func singleValues(params map[string]string) map[string][]string {
	values := make(map[string][]string, len(params))
	for name, v := range params {
		values[name] = []string{v}
	}
	return values
}

func decodeCheckedParameters[T any](params map[string][]string, f decodeFunc[T], check func(T, *value) error) (T, error) {
	p, err := decodeParameters(params, f)
	if err == nil && check != nil {
		err = check(p, nil)
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return p, nil
}
