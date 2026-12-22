package bundle

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strings"
)

// entryFileForRuntime returns the canonical entry-file name expected
// inside a bundle for the given runtime identifier. An empty runtime
// resolves to cs-js for backward compatibility with v0.1 single-file
// manifests that pre-date the runtime discriminator. Unknown runtimes
// also fall back to cs-js so the bundle layer never blocks a publish
// the manifest validator already accepts — the runtime registry takes
// the final call on whether the runtime can actually execute.
func entryFileForRuntime(runtime string) string {
	switch runtime {
	case "cs-python":
		return "function.py"
	case "cs-wasm":
		return "module.wasm"
	default:
		return "function.js"
	}
}

// EntryFile is the file a bundle of the runtime must have: function.js,
// function.py or module.wasm.
func EntryFile(runtime string) string { return entryFileForRuntime(runtime) }

// peekRuntime extracts the manifest.runtime field from the raw bundle
// map. It tolerates a missing or malformed manifest by returning the
// empty string; downstream callers either fail on the missing
// manifest.json check or fall back to the cs-js entry. Keeping the
// helper standalone means we never re-import internal/api here, which
// would create a cycle (api -> bundle -> api).
func peekRuntime(files map[string][]byte) string {
	raw, ok := files["manifest.json"]
	if !ok || len(raw) == 0 {
		return ""
	}
	var probe struct {
		Runtime string `json:"runtime"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return ""
	}
	return probe.Runtime
}

// BuildCanonical packs files into the canonical bundle of a function: a tar
// of the files in path order, with fixed modes and no timestamps, so that
// the same files always make the same bytes. It returns the bundle, its
// hex SHA-256 and its size. The files must hold manifest.json and the entry
// file of the manifest's runtime, and every path must stay inside the
// bundle.
func BuildCanonical(files map[string][]byte) ([]byte, string, int, error) {
	if len(files) == 0 {
		return nil, "", 0, fmt.Errorf("files cannot be empty")
	}
	if _, ok := files["manifest.json"]; !ok {
		return nil, "", 0, fmt.Errorf("manifest.json is required")
	}
	entry := entryFileForRuntime(peekRuntime(files))
	if _, ok := files[entry]; !ok {
		return nil, "", 0, fmt.Errorf("%s is required", entry)
	}

	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, name := range keys {
		clean := filepath.Clean(name)
		if clean != name || !validFilePath(name) {
			_ = tw.Close()
			return nil, "", 0, fmt.Errorf("invalid file path %q", name)
		}
		data := files[name]
		hdr := &tar.Header{
			Name: clean,
			Mode: 0o644,
			Size: int64(len(data)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			_ = tw.Close()
			return nil, "", 0, err
		}
		if _, err := tw.Write(data); err != nil {
			_ = tw.Close()
			return nil, "", 0, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, "", 0, err
	}
	out := buf.Bytes()
	sum := sha256.Sum256(out)
	return out, hex.EncodeToString(sum[:]), len(out), nil
}

// validFilePath reports whether name is a relative path that stays inside
// the bundle: not empty, not absolute, no "." or ".." segment and no
// backslash. Bundles are unpacked to disk by some runtimes, so a name that
// climbs out of the bundle root must never be accepted.
func validFilePath(name string) bool {
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "\\") {
		return false
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

// VerifySHA256 reports whether expected is the hex SHA-256 of data.
func VerifySHA256(data []byte, expected string) bool {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]) == expected
}

// ExtractTar unpacks a bundle into its regular files by path. It refuses a
// path that leaves the bundle and a bundle without manifest.json or the entry
// file of the manifest's runtime.
func ExtractTar(data []byte) (map[string][]byte, error) {
	tr := tar.NewReader(bytes.NewReader(data))
	out := make(map[string][]byte)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if !validFilePath(hdr.Name) {
			return nil, fmt.Errorf("invalid file path %q", hdr.Name)
		}
		content, err := ReadFile(tr, hdr, len(data))
		if err != nil {
			return nil, err
		}
		out[hdr.Name] = content
	}
	if _, ok := out["manifest.json"]; !ok {
		return nil, fmt.Errorf("bundle missing manifest.json")
	}
	entry := entryFileForRuntime(peekRuntime(out))
	if _, ok := out[entry]; !ok {
		return nil, fmt.Errorf("bundle missing %s", entry)
	}
	return out, nil
}

// ReadFile reads the content of the file of tr whose header is hdr, from an
// archive of archiveBytes. A file that fits in the archive, as every file
// but a sparse one does, is read into one buffer of its size; any other is
// read as it comes, so that a header cannot make the reader set aside more
// than the archive holds. The content is the caller's.
func ReadFile(tr *tar.Reader, hdr *tar.Header, archiveBytes int) ([]byte, error) {
	if hdr.Size < 0 || hdr.Size > int64(archiveBytes) {
		return io.ReadAll(tr)
	}
	content := make([]byte, hdr.Size)
	if _, err := io.ReadFull(tr, content); err != nil {
		return nil, err
	}
	return content, nil
}
