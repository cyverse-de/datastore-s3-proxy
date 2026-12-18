package bucketmap

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		m       Map
		wantErr bool
	}{
		{name: "valid", m: Map{"a": {"reads": "/z/home/u/reads", "out-1": "/z/home/u/out"}}},
		{name: "empty", m: Map{}},
		{name: "short name", m: Map{"a": {"ab": "/z/x"}}, wantErr: true},
		{name: "uppercase name", m: Map{"a": {"Reads": "/z/x"}}, wantErr: true},
		{name: "underscore", m: Map{"a": {"my_reads": "/z/x"}}, wantErr: true},
		{name: "leading hyphen", m: Map{"a": {"-reads": "/z/x"}}, wantErr: true},
		{name: "relative path", m: Map{"a": {"reads": "z/x"}}, wantErr: true},
		{name: "unclean path", m: Map{"a": {"reads": "/z/x/../y"}}, wantErr: true},
		{name: "trailing slash", m: Map{"a": {"reads": "/z/x/"}}, wantErr: true},
		{name: "root", m: Map{"a": {"reads": "/"}}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.m.Validate(); (err != nil) != tt.wantErr {
				t.Errorf("Validate() = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestFileReload(t *testing.T) {
	p := filepath.Join(t.TempDir(), "buckets.json")
	write := func(content string, mtime time.Time) {
		t.Helper()
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now().Add(-time.Hour)
	write(`{"agent": {"reads": "/z/reads"}}`, start)

	f, err := NewFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := f.Buckets("agent"); err != nil || b["reads"] != "/z/reads" {
		t.Fatalf("Buckets = %v, %v", b, err)
	}
	if b, err := f.Buckets("stranger"); err != nil || len(b) != 0 {
		t.Fatalf("unknown actor got %v, %v", b, err)
	}

	write(`{"agent": {"output": "/z/out"}}`, start.Add(time.Minute))
	if b, err := f.Buckets("agent"); err != nil || b["output"] != "/z/out" || b["reads"] != "" {
		t.Fatalf("after update, Buckets = %v, %v", b, err)
	}

	write(`{"agent": {"BAD": "/z/out"}}`, start.Add(2*time.Minute))
	if _, err := f.Buckets("agent"); err == nil {
		t.Fatal("an invalid update was accepted")
	}
}
