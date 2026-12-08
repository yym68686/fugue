package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"unicode/utf8"
)

// canonicalizeJSONBytes rewrites valid JSON into Go's encoding/json canonical
// form (compact, object keys sorted lexicographically by unescaped string
// value, preserving numeric literals verbatim) without allocating intermediate
// map[string]any or []any trees.
func canonicalizeJSONBytes(src []byte) ([]byte, error) {
	arena := jsonFieldArenaPool.Get().(*[]jsonObjectField)
	p := jsonCanonicalParser{src: src, arena: (*arena)[:0]}
	out := make([]byte, 0, len(src))
	var err error
	out, err = p.writeValue(out)
	// Clear references before returning the scratch arena to the pool.
	clear(p.arena[:cap(p.arena)])
	if cap(p.arena) <= 16384 {
		*arena = p.arena[:0]
		jsonFieldArenaPool.Put(arena)
	}
	if err != nil {
		return nil, err
	}
	p.skipSpace()
	if p.pos != len(p.src) {
		return nil, fmt.Errorf("unexpected trailing JSON data")
	}
	return out, nil
}

var jsonFieldArenaPool = sync.Pool{
	New: func() any {
		s := make([]jsonObjectField, 0, 256)
		return &s
	},
}

type jsonCanonicalParser struct {
	src   []byte
	pos   int
	arena []jsonObjectField
}

type jsonObjectField struct {
	// keyBytes holds the unescaped UTF-8 key bytes (zero-copy slice of src
	// when the raw key has no escape sequences, or decoded bytes otherwise).
	keyBytes   []byte
	rawKey     []byte
	rawVal     []byte
	needsCanon bool
}

func (p *jsonCanonicalParser) skipSpace() {
	for p.pos < len(p.src) {
		switch p.src[p.pos] {
		case ' ', '\t', '\r', '\n':
			p.pos++
		default:
			return
		}
	}
}

func (p *jsonCanonicalParser) writeValue(dst []byte) ([]byte, error) {
	p.skipSpace()
	if p.pos >= len(p.src) {
		return nil, fmt.Errorf("unexpected end of JSON input")
	}
	switch p.src[p.pos] {
	case '{':
		return p.writeObject(dst)
	case '[':
		return p.writeArray(dst)
	case '"':
		start := p.pos
		if err := p.scanString(); err != nil {
			return nil, err
		}
		return append(dst, p.src[start:p.pos]...), nil
	case 't':
		if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "true" {
			p.pos += 4
			return append(dst, "true"...), nil
		}
		return nil, fmt.Errorf("invalid JSON literal")
	case 'f':
		if p.pos+5 <= len(p.src) && string(p.src[p.pos:p.pos+5]) == "false" {
			p.pos += 5
			return append(dst, "false"...), nil
		}
		return nil, fmt.Errorf("invalid JSON literal")
	case 'n':
		if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "null" {
			p.pos += 4
			return append(dst, "null"...), nil
		}
		return nil, fmt.Errorf("invalid JSON literal")
	default:
		start := p.pos
		if err := p.scanNumber(); err != nil {
			return nil, err
		}
		return append(dst, p.src[start:p.pos]...), nil
	}
}

func (p *jsonCanonicalParser) writeObject(dst []byte) ([]byte, error) {
	p.pos++ // skip '{'
	p.skipSpace()
	if p.pos >= len(p.src) {
		return nil, fmt.Errorf("unterminated JSON object")
	}
	if p.src[p.pos] == '}' {
		p.pos++
		return append(dst, '{', '}'), nil
	}

	base := len(p.arena)
	defer func() {
		clear(p.arena[base:])
		p.arena = p.arena[:base]
	}()

	sorted := true
	hasDup := false

	for {
		p.skipSpace()
		if p.pos >= len(p.src) || p.src[p.pos] != '"' {
			return nil, fmt.Errorf("expected JSON object key")
		}
		keyStart := p.pos
		if err := p.scanString(); err != nil {
			return nil, err
		}
		rawKey := p.src[keyStart:p.pos]
		keyBytes, canonKey, err := decodeJSONKeyBytes(rawKey)
		if err != nil {
			return nil, err
		}
		rawKey = canonKey
		p.skipSpace()
		if p.pos >= len(p.src) || p.src[p.pos] != ':' {
			return nil, fmt.Errorf("expected ':' after object key")
		}
		p.pos++
		p.skipSpace()
		valStart := p.pos
		needsCanon, err := p.skipValue()
		if err != nil {
			return nil, err
		}
		rawVal := p.src[valStart:p.pos]

		if len(p.arena) > base {
			cmp := bytes.Compare(keyBytes, p.arena[len(p.arena)-1].keyBytes)
			if cmp < 0 {
				sorted = false
			} else if cmp == 0 {
				hasDup = true
			}
		}
		p.arena = append(p.arena, jsonObjectField{
			keyBytes:   keyBytes,
			rawKey:     rawKey,
			rawVal:     rawVal,
			needsCanon: needsCanon,
		})

		p.skipSpace()
		if p.pos >= len(p.src) {
			return nil, fmt.Errorf("unterminated JSON object")
		}
		if p.src[p.pos] == '}' {
			p.pos++
			break
		}
		if p.src[p.pos] != ',' {
			return nil, fmt.Errorf("expected ',' or '}' in JSON object")
		}
		p.pos++
	}

	fields := p.arena[base:]
	if !sorted {
		slices.SortStableFunc(fields, func(a, b jsonObjectField) int {
			return bytes.Compare(a.keyBytes, b.keyBytes)
		})
		for i := 1; i < len(fields); i++ {
			if bytes.Equal(fields[i].keyBytes, fields[i-1].keyBytes) {
				hasDup = true
				break
			}
		}
	}
	if hasDup {
		// Mirror encoding/json decoding into map[string]any: last duplicate key wins.
		n := 0
		for i := 0; i < len(fields); i++ {
			if i+1 < len(fields) && bytes.Equal(fields[i].keyBytes, fields[i+1].keyBytes) {
				continue
			}
			fields[n] = fields[i]
			n++
		}
		clear(fields[n:])
		p.arena = p.arena[:base+n]
	}

	end := len(p.arena)
	dst = append(dst, '{')
	for i := base; i < end; i++ {
		if i > base {
			dst = append(dst, ',')
		}
		// Copy field header before recursing so arena growth cannot invalidate references.
		field := p.arena[i]
		dst = append(dst, field.rawKey...)
		dst = append(dst, ':')
		if !field.needsCanon {
			dst = append(dst, field.rawVal...)
		} else {
			savedSrc, savedPos := p.src, p.pos
			p.src, p.pos = field.rawVal, 0
			var err error
			dst, err = p.writeValue(dst)
			p.src, p.pos = savedSrc, savedPos
			if err != nil {
				return nil, err
			}
		}
	}
	dst = append(dst, '}')
	return dst, nil
}

func (p *jsonCanonicalParser) writeArray(dst []byte) ([]byte, error) {
	p.pos++ // skip '['
	p.skipSpace()
	if p.pos >= len(p.src) {
		return nil, fmt.Errorf("unterminated JSON array")
	}
	if p.src[p.pos] == ']' {
		p.pos++
		return append(dst, '[', ']'), nil
	}
	dst = append(dst, '[')
	first := true
	for {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		var err error
		dst, err = p.writeValue(dst)
		if err != nil {
			return nil, err
		}
		p.skipSpace()
		if p.pos >= len(p.src) {
			return nil, fmt.Errorf("unterminated JSON array")
		}
		if p.src[p.pos] == ']' {
			p.pos++
			break
		}
		if p.src[p.pos] != ',' {
			return nil, fmt.Errorf("expected ',' or ']' in JSON array")
		}
		p.pos++
	}
	dst = append(dst, ']')
	return dst, nil
}

// skipValue advances past one JSON value and reports whether it contains any
// nested container (object/array) or internal whitespace that requires
// canonicalization rather than raw byte copy.
func (p *jsonCanonicalParser) skipValue() (bool, error) {
	if p.pos >= len(p.src) {
		return false, fmt.Errorf("unexpected end of JSON value")
	}
	switch p.src[p.pos] {
	case '{':
		depth := 1
		p.pos++
		for p.pos < len(p.src) && depth > 0 {
			switch p.src[p.pos] {
			case '"':
				if err := p.scanString(); err != nil {
					return false, err
				}
			case '{':
				depth++
				p.pos++
			case '}':
				depth--
				p.pos++
			default:
				p.pos++
			}
		}
		if depth != 0 {
			return false, fmt.Errorf("unterminated JSON object")
		}
		return true, nil
	case '[':
		depth := 1
		hasObjOrSpace := false
		p.pos++
		for p.pos < len(p.src) && depth > 0 {
			switch p.src[p.pos] {
			case '"':
				if err := p.scanString(); err != nil {
					return false, err
				}
			case '[':
				depth++
				p.pos++
			case ']':
				depth--
				p.pos++
			case '{', ' ', '\t', '\r', '\n':
				hasObjOrSpace = true
				p.pos++
			default:
				p.pos++
			}
		}
		if depth != 0 {
			return false, fmt.Errorf("unterminated JSON array")
		}
		return hasObjOrSpace, nil
	case '"':
		return false, p.scanString()
	case 't':
		if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "true" {
			p.pos += 4
			return false, nil
		}
		return false, fmt.Errorf("invalid JSON literal")
	case 'f':
		if p.pos+5 <= len(p.src) && string(p.src[p.pos:p.pos+5]) == "false" {
			p.pos += 5
			return false, nil
		}
		return false, fmt.Errorf("invalid JSON literal")
	case 'n':
		if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "null" {
			p.pos += 4
			return false, nil
		}
		return false, fmt.Errorf("invalid JSON literal")
	default:
		return false, p.scanNumber()
	}
}

func (p *jsonCanonicalParser) scanString() error {
	if p.pos >= len(p.src) || p.src[p.pos] != '"' {
		return fmt.Errorf("expected string")
	}
	p.pos++
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == '"' {
			p.pos++
			return nil
		}
		if c == '\\' {
			p.pos += 2
			if p.pos > len(p.src) {
				return fmt.Errorf("unterminated string escape")
			}
			continue
		}
		if c < 0x20 {
			return fmt.Errorf("control character in string")
		}
		p.pos++
	}
	return fmt.Errorf("unterminated JSON string")
}

func (p *jsonCanonicalParser) scanNumber() error {
	start := p.pos
	if p.pos < len(p.src) && p.src[p.pos] == '-' {
		p.pos++
	}
	if p.pos >= len(p.src) {
		return fmt.Errorf("invalid JSON number")
	}
	if p.src[p.pos] == '0' {
		p.pos++
	} else if p.src[p.pos] >= '1' && p.src[p.pos] <= '9' {
		p.pos++
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
	} else {
		return fmt.Errorf("invalid JSON number")
	}
	if p.pos < len(p.src) && p.src[p.pos] == '.' {
		p.pos++
		digits := 0
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
			digits++
		}
		if digits == 0 {
			return fmt.Errorf("invalid JSON fraction")
		}
	}
	if p.pos < len(p.src) && (p.src[p.pos] == 'e' || p.src[p.pos] == 'E') {
		p.pos++
		if p.pos < len(p.src) && (p.src[p.pos] == '+' || p.src[p.pos] == '-') {
			p.pos++
		}
		digits := 0
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
			digits++
		}
		if digits == 0 {
			return fmt.Errorf("invalid JSON exponent")
		}
	}
	if p.pos == start {
		return fmt.Errorf("invalid JSON number")
	}
	return nil
}

func decodeJSONKeyBytes(rawKey []byte) ([]byte, []byte, error) {
	inner := rawKey[1 : len(rawKey)-1]
	if bytes.IndexByte(inner, '\\') < 0 && utf8.Valid(inner) {
		return inner, rawKey, nil
	}
	var s string
	if err := json.Unmarshal(rawKey, &s); err != nil {
		return nil, nil, err
	}
	canonKey, err := json.Marshal(s)
	if err != nil {
		return nil, nil, err
	}
	return []byte(s), canonKey, nil
}
