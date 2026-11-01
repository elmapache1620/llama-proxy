package main

// usage_vllm.go — panel S6: real token counts from the upstream usage block.
//
// Modeled on llama-swap's internal/server/usage/vllm.go (github.com/mostlygeek/
// llama-swap @ c803e04 — MIT, Benson Wong 2024; see PORTED.md): the same
// "usage block from the response, bytes/4 when absent" semantics, rewritten
// stdlib-only — their extractor rides on gjson + their store framework, and
// the panel build plan (§1) excludes their usage package so go.mod stays at
// yaml.v3 + go-sqlite3.
//
// The router never buffers the response (C12.1): tailReader rides the
// existing unbuffered copy and retains only the last usageWindowSize bytes,
// which is where vLLM/OpenAI place usage — non-stream: the last top-level
// JSON field; stream: the final data chunk before [DONE], present ONLY when
// the client sent stream_options.include_usage. When no usage block is in
// the tail, the caller keeps the bytes/4 estimate and the row carries
// src=estimate.

import (
	"bytes"
	"encoding/json"
	"io"
)

// usageWindowSize — 256 KiB of response tail. The usage object is a few
// hundred bytes at the end of the document; 256 KiB covers responses far
// larger than any single completion while costing one allocation.
const usageWindowSize = 256 * 1024

// usageBlock — the OpenAI/vLLM usage object.
type usageBlock struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
}

// ok — a usable block has at least one non-zero counter (a zero-zero block
// is indistinguishable from "not found"; the estimate stands in).
func (u usageBlock) ok() bool { return u.PromptTokens > 0 || u.CompletionTokens > 0 }

// tailReader — wraps the upstream body: every Read passes through unchanged
// (the unbuffered flush contract is untouched), and a bounded ring retains
// the response tail for post-completion usage extraction.
type tailReader struct {
	r    io.Reader
	buf  []byte // ring of the last usageWindowSize bytes
	pos  int    // next write position
	full bool   // the ring has wrapped at least once
}

func newTailReader(r io.Reader) *tailReader {
	return &tailReader{r: r, buf: make([]byte, usageWindowSize)}
}

func (t *tailReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 {
		remain := len(t.buf) - t.pos
		if n < remain {
			copy(t.buf[t.pos:], p[:n])
			t.pos += n
		} else {
			copy(t.buf[t.pos:], p[:remain])
			t.pos = 0
			t.full = true
			if n > remain {
				copy(t.buf, p[remain:n])
				t.pos = n - remain
			}
		}
	}
	return n, err
}

// tail — the retained bytes in response order (empty when nothing was read).
// A feed that is an exact multiple of the ring ends at pos==0 with the ring
// FULLY populated — that is "whole buffer", not "empty".
func (t *tailReader) tail() []byte {
	if !t.full {
		return t.buf[:t.pos]
	}
	if t.pos == 0 {
		out := make([]byte, len(t.buf))
		copy(out, t.buf)
		return out
	}
	out := make([]byte, len(t.buf))
	copy(out, t.buf[t.pos:])
	copy(out[len(t.buf)-t.pos:], t.buf[:t.pos])
	return out
}

// extractUsage — recover the usage block from the retained response tail.
//
//	stream     SSE: the LAST data chunk carrying a usage object — vLLM emits
//	           it only when stream_options.include_usage was requested,
//	           positioned after the final content chunk and before [DONE].
//	non-stream one JSON document: parse the whole tail when the document
//	           fits; otherwise decode the object after the LAST "usage" key
//	           (usage is the document's last field, so any earlier hit is
//	           content text and the last occurrence wins).
//
// ok=false → no usable usage block; the caller keeps the bytes/4 estimate.
func extractUsage(tail []byte, stream bool) (usageBlock, bool) {
	if stream {
		lines := bytes.Split(tail, []byte("\n"))
		for i := len(lines) - 1; i >= 0; i-- {
			line := bytes.TrimSpace(lines[i])
			if !bytes.HasPrefix(line, []byte("data:")) {
				continue
			}
			payload := bytes.TrimSpace(line[len("data:"):])
			if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
				continue
			}
			var chunk struct {
				Usage usageBlock `json:"usage"`
			}
			if json.Unmarshal(payload, &chunk) == nil && chunk.Usage.ok() {
				return chunk.Usage, true
			}
		}
		return usageBlock{}, false
	}

	var u usageBlock
	// Whole document in the window? (the common case for real completions)
	var doc struct {
		Usage usageBlock `json:"usage"`
	}
	if json.Unmarshal(tail, &doc) == nil && doc.Usage.ok() {
		return doc.Usage, true
	}
	// Document larger than the window: walk "usage" key occurrences from
	// the end; decode the object each one carries until one yields counts.
	idx := bytes.LastIndex(tail, []byte(`"usage"`))
	for idx >= 0 {
		if k := bytes.IndexByte(tail[idx:], '{'); k >= 0 {
			u = usageBlock{}
			if json.NewDecoder(bytes.NewReader(tail[idx+k:])).Decode(&u) == nil && u.ok() {
				return u, true
			}
		}
		idx = bytes.LastIndex(tail[:idx], []byte(`"usage"`))
	}
	return usageBlock{}, false
}
