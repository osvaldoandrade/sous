package bundle

import (
	"archive/tar"
	"bytes"
	"testing"
)

func TestBuildCanonicalRejectsPathsOutsideTheBundle(t *testing.T) {
	manifest := []byte(`{"runtime":"cs-js"}`)
	for _, name := range []string{"../evil.js", "/etc/passwd", "a/../../b.js", `a\b.js`, "a//b.js", "./x.js", ""} {
		_, _, _, err := BuildCanonical(map[string][]byte{
			"manifest.json": manifest,
			"function.js":   []byte("export default function(){}"),
			name:            []byte("x"),
		})
		if err == nil {
			t.Errorf("BuildCanonical accepted file path %q", name)
		}
	}
	if _, _, _, err := BuildCanonical(map[string][]byte{
		"manifest.json":  manifest,
		"function.js":    []byte("export default function(){}"),
		"lib/helpers.js": []byte("x"),
	}); err != nil {
		t.Fatalf("a nested relative path must be accepted: %v", err)
	}
}

func TestExtractTarRejectsPathsOutsideTheBundle(t *testing.T) {
	for _, name := range []string{"../evil.js", "/abs.js", "a/../../b.js"} {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		for file, content := range map[string]string{"manifest.json": `{"runtime":"cs-js"}`, "function.js": "x", name: "x"} {
			if err := tw.WriteHeader(&tar.Header{Name: file, Mode: 0o644, Size: int64(len(content)), Typeflag: tar.TypeReg}); err != nil {
				t.Fatal(err)
			}
			if _, err := tw.Write([]byte(content)); err != nil {
				t.Fatal(err)
			}
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := ExtractTar(buf.Bytes()); err == nil {
			t.Errorf("ExtractTar accepted file path %q", name)
		}
	}
}
