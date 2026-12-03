// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/hmdsefi/tenure/gossip"
)

// TestATGSP21Logging checks the logging adapter: memberlist's lines reach Config.Logger at their
// levels, without the prefixes, with component=gossip; with a nil Logger they are discarded.
func TestATGSP21Logging(t *testing.T) {
	rec := &recorder{min: slog.LevelDebug}
	m, err := gossip.Members(gossip.Config{Logger: slog.New(rec)})
	if err != nil {
		t.Fatal(err)
	}
	l := gossip.EffectiveConfig(m).Logger
	l.Printf("[DEBUG] memberlist: a")
	l.Printf("[INFO] memberlist: b")
	l.Printf("[WARN] memberlist: c")
	l.Printf("[ERR] memberlist: d")
	l.Printf("e")
	l.Printf("[ERROR] f")
	l.Printf("[ERR] Failed to shutdown transport: g")
	l.Printf("[WARN] memberlist: two\nlines")
	want := []string{
		"DEBUG a component=gossip",
		"INFO b component=gossip",
		"WARN c component=gossip",
		"ERROR d component=gossip",
		"INFO e component=gossip",
		"ERROR f component=gossip",
		"ERROR Failed to shutdown transport: g component=gossip",
		"WARN two\nlines component=gossip",
	}
	if got := rec.lines(); !slices.Equal(got, want) {
		t.Errorf("records:\n  %q\nwant:\n  %q", got, want)
	}

	// A disabled level is not logged.
	quiet := &recorder{min: slog.LevelWarn}
	m, err = gossip.Members(gossip.Config{Logger: slog.New(quiet)})
	if err != nil {
		t.Fatal(err)
	}
	l = gossip.EffectiveConfig(m).Logger
	l.Printf("[DEBUG] memberlist: a")
	l.Printf("[ERR] memberlist: d")
	if got := quiet.lines(); !slices.Equal(got, []string{"ERROR d component=gossip"}) {
		t.Errorf("records at warn and above: %q, want only d", got)
	}

	// A nil Logger discards the lines: they reach neither slog's default logger nor the log
	// package's.
	def := &recorder{min: slog.LevelDebug}
	old := slog.Default()
	slog.SetDefault(slog.New(def))
	defer slog.SetDefault(old)
	m, err = gossip.Members(gossip.Config{})
	if err != nil {
		t.Fatal(err)
	}
	gossip.EffectiveConfig(m).Logger.Printf("[ERR] memberlist: discarded")
	if got := def.lines(); len(got) != 0 {
		t.Errorf("with a nil Logger, the default logger got %q, want nothing", got)
	}
}

// recorder is a slog.Handler that keeps each record as "LEVEL message key=value...".
type recorder struct {
	min   slog.Level
	mu    sync.Mutex
	recs  []string
	attrs []slog.Attr
}

func (r *recorder) Enabled(_ context.Context, l slog.Level) bool { return l >= r.min }

func (r *recorder) Handle(_ context.Context, rec slog.Record) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s", rec.Level, rec.Message)
	for _, a := range r.attrs {
		fmt.Fprintf(&b, " %s=%s", a.Key, a.Value)
	}
	rec.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%s", a.Key, a.Value)
		return true
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recs = append(r.recs, b.String())
	return nil
}

func (r *recorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	r.mu.Lock()
	defer r.mu.Unlock()
	return &recorder{min: r.min, attrs: append(slices.Clone(r.attrs), attrs...)}
}

func (r *recorder) WithGroup(string) slog.Handler { return r }

// lines returns the records so far.
func (r *recorder) lines() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.recs)
}
