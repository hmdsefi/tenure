// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hmdsefi/tenure"
)

// A lineWriter writes whole lines from any number of goroutines.
type lineWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lineWriter) writeLine(b []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = l.w.Write(append(b, '\n'))
}

// An eventLog writes each event of a node in the encoding of debughttp: seq, time and kind, then
// the attributes of the event's log record. The node writes an event's log record and then calls
// OnEvent on the same goroutine, so the record's attributes are at hand when OnEvent runs. Reading
// the events from debughttp instead would lose those that its limited list drops in a burst.
type eventLog struct {
	out   *lineWriter
	attrs []slog.Attr // of the last log record
}

func newEventLog(out *lineWriter) *eventLog { return &eventLog{out: out} }

func (l *eventLog) logger() *slog.Logger { return slog.New(l) }

// Enabled accepts every level.
func (l *eventLog) Enabled(context.Context, slog.Level) bool { return true }

// WithAttrs drops the attributes: the node sets member and holder with it, which no event object
// has. WithGroup changes nothing; the node does not use it.
func (l *eventLog) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *eventLog) WithGroup(string) slog.Handler      { return l }

// Handle keeps the record's attributes.
func (l *eventLog) Handle(_ context.Context, r slog.Record) error {
	l.attrs = l.attrs[:0]
	r.Attrs(func(a slog.Attr) bool {
		l.attrs = append(l.attrs, a)
		return true
	})
	return nil
}

func (l *eventLog) onEvent(e tenure.Event) {
	var b bytes.Buffer
	b.WriteString(`{"event":{"seq":`)
	writeValue(&b, e.Seq)
	b.WriteString(`,"time":`)
	writeValue(&b, e.Time.UTC().Format(time.RFC3339Nano))
	b.WriteString(`,"kind":`)
	writeValue(&b, e.Kind.String())
	for _, a := range l.attrs {
		b.WriteByte(',')
		writeValue(&b, a.Key)
		b.WriteByte(':')
		switch v := a.Value.Any().(type) {
		case error:
			writeValue(&b, v.Error())
		case time.Duration:
			writeValue(&b, v.String())
		default:
			writeValue(&b, v)
		}
	}
	b.WriteString("}}")
	l.out.writeLine(b.Bytes())
}

// writeValue appends v as JSON, without escaping characters such as '<'.
func writeValue(b *bytes.Buffer, v any) {
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		b.WriteString("null")
		return
	}
	b.Truncate(b.Len() - 1) // the newline of Encode
}

// requestCounts counts the requests sent to the Kubernetes API by method and resource path: the
// URL's path without the object's name.
type requestCounts struct {
	mu sync.Mutex
	n  map[requestKind]int64
}

type requestKind struct{ method, path string }

func newRequestCounts() *requestCounts {
	return &requestCounts{n: make(map[requestKind]int64)}
}

// wrap returns a RoundTripper that counts each request and sends it with next.
func (c *requestCounts) wrap(next http.RoundTripper) http.RoundTripper {
	return roundTripper(func(r *http.Request) (*http.Response, error) {
		c.mu.Lock()
		c.n[requestKind{r.Method, resourcePath(r.URL.Path)}]++
		c.mu.Unlock()
		return next.RoundTrip(r)
	})
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// resourcePath cuts the object's name off the path of a request for a namespaced resource:
// /apis/<group>/<version>/namespaces/<namespace>/<resource>/<name> and /api/<version>/… alike.
func resourcePath(path string) string {
	parts := strings.Split(path, "/")
	if i := slices.Index(parts, "namespaces"); i >= 0 && len(parts) > i+3 {
		parts = parts[:i+3]
	}
	return strings.Join(parts, "/")
}

// requestCount is one kind of request in a line of counts.
type requestCount struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Count  int64  `json:"count"`
}

// write writes a line with the counts so far, sorted by path and method.
func (c *requestCounts) write(out *lineWriter) {
	line := struct {
		UnixNano int64          `json:"unix_nano"`
		Requests []requestCount `json:"requests"`
	}{Requests: []requestCount{}}
	c.mu.Lock()
	line.UnixNano = time.Now().UnixNano()
	for k, n := range c.n {
		line.Requests = append(line.Requests, requestCount{k.method, k.path, n})
	}
	c.mu.Unlock()
	slices.SortFunc(line.Requests, func(a, b requestCount) int {
		return strings.Compare(a.Path+" "+a.Method, b.Path+" "+b.Method)
	})
	b, err := json.Marshal(line)
	if err != nil {
		return // no value of the line can fail to encode
	}
	out.writeLine(b)
}

// report writes the counts now and then every period. The function it returns stops that and
// writes them once more.
func (c *requestCounts) report(out *lineWriter, period time.Duration) (stop func()) {
	c.write(out)
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(period)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				c.write(out)
			case <-quit:
				c.write(out)
				return
			}
		}
	}()
	return func() {
		close(quit)
		<-done
	}
}
