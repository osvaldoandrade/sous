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

// tarOf packs files, in order, as regular files.
func tarOf(t *testing.T, files ...[2]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, f := range files {
		if err := tw.WriteHeader(&tar.Header{Name: f[0], Mode: 0o644, Size: int64(len(f[1])), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(f[1])); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// ExtractForRuntime checks a bundle as ExtractTar does: it fails every bundle
// ExtractTar fails, with the same error, and finds the same content in every
// file it reads. It leaves out only files after a manifest whose runtime it
// was told to skip, and says so.
func TestExtractForRuntimeChecksABundleAsExtractTarDoes(t *testing.T) {
	wasm := `{"runtime":"cs-wasm"}`
	module := string(bytes.Repeat([]byte{0x61}, 3000))
	whole := tarOf(t, [2]string{"manifest.json", wasm}, [2]string{"module.wasm", module})
	skipWASM := func(runtime string) bool { return runtime == "cs-wasm" }
	for _, tc := range []struct {
		name    string
		bundle  []byte
		skipped bool
	}{
		{"cs-js", tarOf(t, [2]string{"function.js", "x"}, [2]string{"manifest.json", `{"runtime":"cs-js"}`}), false},
		{"cs-wasm", whole, true},
		{"cs-wasm, the module first", tarOf(t, [2]string{"a.wasm", "m"}, [2]string{"manifest.json", wasm}, [2]string{"module.wasm", module}), true},
		{"cs-python", tarOf(t, [2]string{"manifest.json", `{"runtime":"cs-python"}`}, [2]string{"function.py", "x"}), false},
		{"no runtime", tarOf(t, [2]string{"manifest.json", `{}`}, [2]string{"function.js", "x"}), false},
		{"another manifest after it", tarOf(t, [2]string{"manifest.json", wasm}, [2]string{"function.js", "x"}, [2]string{"manifest.json", `{"runtime":"cs-js"}`}), true},
		{"not a tar", []byte("not-a-tar"), false},
		{"empty", nil, false},
		{"no manifest", tarOf(t, [2]string{"function.js", "x"}), false},
		{"no entry", tarOf(t, [2]string{"manifest.json", wasm}, [2]string{"function.js", "x"}), false},
		{"a path out of the bundle after the manifest", tarOf(t, [2]string{"manifest.json", wasm}, [2]string{"module.wasm", "m"}, [2]string{"../evil", "x"}), false},
		{"cut in the module", whole[:512+512+512+1000], false},
		{"cut in the manifest", whole[:512+10], false},
		{"without its end", whole[:len(whole)-1024], true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			all, extractErr := ExtractTar(tc.bundle)
			files, kept, err := ExtractForRuntime(tc.bundle, skipWASM)
			if (extractErr == nil) != (err == nil) || (err != nil && err.Error() != extractErr.Error()) {
				t.Fatalf("ExtractForRuntime failed with %v, ExtractTar with %v", err, extractErr)
			}
			if err != nil {
				return
			}
			if kept == tc.skipped {
				t.Fatalf("whole = %t, want %t", kept, !tc.skipped)
			}
			for name, content := range files {
				if !bytes.Equal(content, all[name]) {
					t.Fatalf("%s holds %q, ExtractTar found %q", name, content, all[name])
				}
			}
			if kept && len(files) != len(all) {
				t.Fatalf("a whole extraction has %d files, ExtractTar %d", len(files), len(all))
			}
		})
	}
}
