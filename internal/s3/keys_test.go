package s3

import (
	"net/url"
	"strings"
	"testing"
)

func TestObjectPath(t *testing.T) {
	dir := &bucket{name: "reads", root: "/z/home/u/reads"}
	file := &bucket{name: "single", root: "/z/home/u/one.txt", file: true}
	tests := []struct {
		name    string
		b       *bucket
		key     string
		want    string
		wantErr bool
	}{
		{name: "simple", b: dir, key: "a.txt", want: "/z/home/u/reads/a.txt"},
		{name: "nested", b: dir, key: "x/y/z.txt", want: "/z/home/u/reads/x/y/z.txt"},
		{name: "folder", b: dir, key: "x/", want: "/z/home/u/reads/x"},
		{name: "dots in names", b: dir, key: "..a/b..", want: "/z/home/u/reads/..a/b.."},
		{name: "file bucket", b: file, key: "one.txt", want: "/z/home/u/one.txt"},
		{name: "file bucket other key", b: file, key: "two.txt", wantErr: true},
		{name: "empty", b: dir, key: "", wantErr: true},
		{name: "slash only", b: dir, key: "/", wantErr: true},
		{name: "leading slash", b: dir, key: "/a", wantErr: true},
		{name: "double slash", b: dir, key: "a//b", wantErr: true},
		{name: "dot", b: dir, key: "a/./b", wantErr: true},
		{name: "dot dot", b: dir, key: "a/../../etc", wantErr: true},
		{name: "trailing dot dot", b: dir, key: "a/..", wantErr: true},
		{name: "nul", b: dir, key: "a\x00b", wantErr: true},
		{name: "invalid utf-8", b: dir, key: "a\xffb", wantErr: true},
		{name: "too long", b: dir, key: strings.Repeat("a", maxKeyLength+1), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.b.objectPath(tt.key)
			if (err != nil) != tt.wantErr {
				t.Fatalf("objectPath(%q) error = %v, wantErr %v", tt.key, err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("objectPath(%q) = %q, want %q", tt.key, got, tt.want)
			}
		})
	}
}

func TestEncodeKey(t *testing.T) {
	tests := []struct{ in, want string }{
		{"plain/path-1_2.~txt", "plain/path-1_2.~txt"},
		{"with space", "with+space"},
		{"plus+sign", "plus%2Bsign"},
		{"ünï", "%C3%BCn%C3%AF"},
		{"a&b=c?d#e%", "a%26b%3Dc%3Fd%23e%25"},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got := encodeKey(tt.in)
			if got != tt.want {
				t.Errorf("encodeKey(%q) = %q, want %q", tt.in, got, tt.want)
			}
			// Clients decode with form unescaping, so it must round-trip.
			if back, err := url.QueryUnescape(got); err != nil || back != tt.in {
				t.Errorf("QueryUnescape(%q) = %q, %v", got, back, err)
			}
		})
	}
}
