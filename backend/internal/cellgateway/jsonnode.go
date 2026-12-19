package cellgateway

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

type jType int

const (
	jNone jType = iota
	jNull
	jFalse
	jTrue
	jNumber
	jString
	jJSON
)

type jKV struct {
	Key string
	Val jNode
}

// jNode is a lightweight, zero-external-dependency JSON AST node backed by
// Go's standard encoding/json decoder (preserving exact key order and duplicate
// object keys for hasAmbiguousJSONFields security checks).
type jNode struct {
	Type  jType
	Str   string
	isObj bool
	isArr bool
	obj   []jKV
	arr   []jNode
}

func jValidBytes(data []byte) bool {
	return json.Valid(data)
}

func jParse(data string) jNode {
	return jParseBytes([]byte(data))
}

func jParseBytes(data []byte) jNode {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return jNode{}
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	node, ok := decodeJNode(dec)
	if !ok {
		return jNode{}
	}
	return node
}

func jGet(data, path string) jNode {
	return jParse(data).Get(path)
}

func jGetBytes(data []byte, path string) jNode {
	return jParseBytes(data).Get(path)
}

func decodeJNode(dec *json.Decoder) (jNode, bool) {
	tok, err := dec.Token()
	if err != nil {
		return jNode{}, false
	}
	switch v := tok.(type) {
	case json.Delim:
		switch v {
		case '{':
			var pairs []jKV
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return jNode{}, false
				}
				key, ok := kt.(string)
				if !ok {
					return jNode{}, false
				}
				val, ok := decodeJNode(dec)
				if !ok {
					return jNode{}, false
				}
				pairs = append(pairs, jKV{Key: key, Val: val})
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim('}') {
				return jNode{}, false
			}
			return jNode{Type: jJSON, isObj: true, obj: pairs}, true
		case '[':
			var items []jNode
			for dec.More() {
				item, ok := decodeJNode(dec)
				if !ok {
					return jNode{}, false
				}
				items = append(items, item)
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim(']') {
				return jNode{}, false
			}
			return jNode{Type: jJSON, isArr: true, arr: items}, true
		default:
			return jNode{}, false
		}
	case string:
		return jNode{Type: jString, Str: v}, true
	case json.Number:
		return jNode{Type: jNumber, Str: string(v)}, true
	case bool:
		if v {
			return jNode{Type: jTrue, Str: "true"}, true
		}
		return jNode{Type: jFalse, Str: "false"}, true
	case nil:
		return jNode{Type: jNull}, true
	default:
		return jNode{}, false
	}
}

func (n jNode) Exists() bool {
	return n.Type != jNone
}

func (n jNode) IsObject() bool {
	return n.Type == jJSON && n.isObj
}

func (n jNode) IsArray() bool {
	return n.Type == jJSON && n.isArr
}

func (n jNode) String() string {
	switch n.Type {
	case jString, jNumber, jTrue, jFalse:
		return n.Str
	case jJSON:
		var buf bytes.Buffer
		n.writeRawJSON(&buf)
		return buf.String()
	default:
		return ""
	}
}

func (n jNode) writeRawJSON(buf *bytes.Buffer) {
	switch n.Type {
	case jNull:
		_, _ = buf.WriteString("null")
	case jTrue:
		_, _ = buf.WriteString("true")
	case jFalse:
		_, _ = buf.WriteString("false")
	case jNumber:
		_, _ = buf.WriteString(n.Str)
	case jString:
		raw, err := json.Marshal(n.Str)
		if err == nil {
			_, _ = buf.Write(raw)
		}
	case jJSON:
		if n.isObj {
			_ = buf.WriteByte('{')
			for i, kv := range n.obj {
				if i > 0 {
					_ = buf.WriteByte(',')
				}
				kraw, _ := json.Marshal(kv.Key)
				_, _ = buf.Write(kraw)
				_ = buf.WriteByte(':')
				kv.Val.writeRawJSON(buf)
			}
			_ = buf.WriteByte('}')
		} else if n.isArr {
			_ = buf.WriteByte('[')
			for i, item := range n.arr {
				if i > 0 {
					_ = buf.WriteByte(',')
				}
				item.writeRawJSON(buf)
			}
			_ = buf.WriteByte(']')
		}
	}
}

func (n jNode) Int() int64 {
	switch n.Type {
	case jNumber, jString:
		if i, err := strconv.ParseInt(strings.TrimSpace(n.Str), 10, 64); err == nil {
			return i
		}
		if f, err := strconv.ParseFloat(strings.TrimSpace(n.Str), 64); err == nil {
			return int64(f)
		}
		return 0
	case jTrue:
		return 1
	default:
		return 0
	}
}

func (n jNode) Array() []jNode {
	if n.IsArray() {
		return n.arr
	}
	return nil
}

func (n jNode) ForEach(fn func(key, value jNode) bool) {
	if n.IsObject() {
		for _, kv := range n.obj {
			if !fn(jNode{Type: jString, Str: kv.Key}, kv.Val) {
				return
			}
		}
		return
	}
	if n.IsArray() {
		for idx, item := range n.arr {
			if !fn(jNode{Type: jNumber, Str: strconv.Itoa(idx)}, item) {
				return
			}
		}
	}
}

func (n jNode) Get(path string) jNode {
	if path == "" {
		return n
	}
	cur := n
	for {
		seg := path
		rest := ""
		if dot := strings.IndexByte(path, '.'); dot >= 0 {
			seg = path[:dot]
			rest = path[dot+1:]
		}
		if !cur.IsObject() {
			return jNode{}
		}
		found := false
		for _, kv := range cur.obj {
			if kv.Key == seg {
				cur = kv.Val
				found = true
				break
			}
		}
		if !found {
			return jNode{}
		}
		if rest == "" {
			return cur
		}
		path = rest
	}
}
