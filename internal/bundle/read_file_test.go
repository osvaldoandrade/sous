package bundle

import (
	"archive/tar"
	"bytes"
	"testing"
)

// A header that claims more than the archive holds sets aside no more than
// the archive: the file is read as it comes, and is short.
func TestReadFileTakesAHeaderAtItsWordOnlyWithinTheArchive(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: "module.wasm", Mode: 0o644, Size: 1 << 40, Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("short")); err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(bytes.NewReader(buf.Bytes()))
	hdr, err := tr.Next()
	if err != nil {
		t.Fatal(err)
	}
	if content, err := ReadFile(tr, hdr, buf.Len()); err == nil {
		t.Fatalf("a file cut short was read: %d bytes", len(content))
	}
}
