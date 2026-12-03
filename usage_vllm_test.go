package main

// usage_vllm_test.go — S6 extractor + tail ring, pure-function unit tests.

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestExtractUsageNonStream(t *testing.T) {
	doc := `{"id":"c1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`
	u, ok := extractUsage([]byte(doc), false)
	if !ok || u.PromptTokens != 5 || u.CompletionTokens != 3 {
		t.Fatalf("full doc: ok=%v u=%+v", ok, u)
	}

	noUsage := `{"id":"c1","object":"chat.completion","choices":[],"usage":null}`
	if _, ok := extractUsage([]byte(noUsage), false); ok {
		t.Fatal("usage:null must not parse as a usage block")
	}

	// 4xx error body — no usage field at all.
	if _, ok := extractUsage([]byte(`{"error":{"message":"bad request"}}`), false); ok {
		t.Fatal("error body must not parse as a usage block")
	}
}

func TestExtractUsageNonStreamTruncatedDoc(t *testing.T) {
	// The response was LARGER than the window: the tail starts mid-document,
	// so the whole-tail JSON parse fails and the last-"usage"-key decode path
	// must find the block.
	prefix := strings.Repeat(`"choices":[{"message":{"content":"x"`, 1000)
	tail := prefix + `},"usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9}}`
	u, ok := extractUsage([]byte(tail), false)
	if !ok || u.PromptTokens != 7 || u.CompletionTokens != 2 {
		t.Fatalf("truncated doc: ok=%v u=%+v", ok, u)
	}
}

func TestExtractUsageNonStreamContentTrap(t *testing.T) {
	// The completion CONTENT quotes a "usage" key (escaped in real JSON);
	// the real block is the LAST occurrence — the walk must land on it.
	tail := strings.Repeat(`"choices":[{"message":{"content":"\"usage\" is a word"`+"\n", 500) +
		`},"usage":{"prompt_tokens":4,"completion_tokens":1,"total_tokens":5}}`
	u, ok := extractUsage([]byte(tail), false)
	if !ok || u.PromptTokens != 4 || u.CompletionTokens != 1 {
		t.Fatalf("content trap: ok=%v u=%+v", ok, u)
	}
}

func TestExtractUsageStream(t *testing.T) {
	sse := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"hi\"},\"index\":0}]}\n\n" +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\n" +
		"data: [DONE]\n\n"
	u, ok := extractUsage([]byte(sse), true)
	if !ok || u.PromptTokens != 5 || u.CompletionTokens != 3 {
		t.Fatalf("stream w/ usage: ok=%v u=%+v", ok, u)
	}

	// vLLM sends NO usage chunk unless stream_options.include_usage was set.
	noUsage := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"hi\"},\"index\":0}]}\n\n" +
		"data: [DONE]\n\n"
	if _, ok := extractUsage([]byte(noUsage), true); ok {
		t.Fatal("stream without include_usage must yield no usage block")
	}

	// Window cut mid-first-chunk: the first line is a fragment (unparseable)
	// and must be skipped cleanly; the real usage chunk is still found.
	frag := "data: {\"choices\":[{\"delta\":{\"content\":" + "\n\n" +
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":1,\"total_tokens\":10}}\n\n" +
		"data: [DONE]\n\n"
	u, ok = extractUsage([]byte(frag), true)
	if !ok || u.PromptTokens != 9 || u.CompletionTokens != 1 {
		t.Fatalf("stream fragment-first: ok=%v u=%+v", ok, u)
	}
}

func TestExtractUsageEmpty(t *testing.T) {
	if _, ok := extractUsage(nil, false); ok {
		t.Fatal("empty tail must not yield usage")
	}
	if _, ok := extractUsage(nil, true); ok {
		t.Fatal("empty stream tail must not yield usage")
	}
	if _, ok := extractUsage([]byte("data: [DONE]\n\n"), true); ok {
		t.Fatal("bare [DONE] must not yield usage")
	}
}

func TestExtractUsageZeroBlock(t *testing.T) {
	// A zero-zero block is indistinguishable from not-found → estimate stands.
	doc := `{"choices":[],"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}`
	if _, ok := extractUsage([]byte(doc), false); ok {
		t.Fatal("zero block must be treated as not found")
	}
}

// oddReader feeds the reader in deliberately uneven sizes to exercise the
// ring's wrap math.
type oddReader struct{ rest []byte }

func (o *oddReader) Read(p []byte) (int, error) {
	if len(o.rest) == 0 {
		return 0, io.EOF
	}
	n := 7 + (len(p) % 13) // uneven, sometimes larger than p? no: 7..19
	if n > len(p) {
		n = len(p)
	}
	if n > len(o.rest) {
		n = len(o.rest)
	}
	copy(p, o.rest[:n])
	o.rest = o.rest[n:]
	return n, nil
}

func TestTailReaderRing(t *testing.T) {
	// Small feed: the whole thing is the tail, in order.
	small := []byte("hello tail world")
	tr := newTailReader(&oddReader{rest: small})
	io.Copy(io.Discard, tr)
	if got := string(tr.tail()); got != string(small) {
		t.Fatalf("small feed: got %q", got)
	}

	// Large feed: only the last usageWindowSize bytes survive, in order.
	big := bytes.Repeat([]byte("abcdefgh"), 64*1024) // 512 KiB
	tr = newTailReader(&oddReader{rest: big})
	io.Copy(io.Discard, tr)
	want := big[len(big)-usageWindowSize:]
	if got := tr.tail(); !bytes.Equal(got, want) {
		t.Fatalf("ring: len=%d, first32=%q want %q (last32=%q)", len(got), got[:32], want[:32], want[len(want)-32:])
	}

	// Non-multiple wrap: the tail spans both halves of the ring (pos != 0).
	wrap := bytes.Repeat([]byte("abcdefgh"), 48*1024) // 384 KiB
	tr = newTailReader(&oddReader{rest: wrap})
	io.Copy(io.Discard, tr)
	want = wrap[len(wrap)-usageWindowSize:]
	if got := tr.tail(); !bytes.Equal(got, want) {
		t.Fatalf("ring wrap: len=%d, first32=%q want %q (last32=%q)", len(got), got[:32], want[:32], want[len(want)-32:])
	}
}

func TestTailReaderEmpty(t *testing.T) {
	tr := newTailReader(strings.NewReader(""))
	if n := tr.tail(); len(n) != 0 {
		t.Fatalf("empty: got %d bytes", len(n))
	}
}
