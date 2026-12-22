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
	return runtimeOf(files["manifest.json"])
}

// runtimeOf is the runtime the manifest raw names, or "" when it names none
// or cannot be read (see peekRuntime).
func runtimeOf(raw []byte) string {
	if len(raw) == 0 {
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
	files, _, err := extract(data, nil)
	return files, err
}

// ExtractForRuntime unpacks and checks a bundle as ExtractTar does, and fails
// as it would, but once it read manifest.json it leaves out the content of
// the files that follow when skip says so of the runtime the manifest names:
// a runner that hands such a bundle to another runtime needs nothing but the
// manifest. whole says that no file was left out. The files of a canonical
// bundle are in path order, so the manifest comes before module.wasm.
func ExtractForRuntime(data []byte, skip func(runtime string) bool) (files map[string][]byte, whole bool, err error) {
	return extract(data, skip)
}

// extract is ExtractTar, leaving out what skip says (ExtractForRuntime); a
// nil skip leaves out nothing.
func extract(data []byte, skip func(runtime string) bool) (map[string][]byte, bool, error) {
	tr := tar.NewReader(bytes.NewReader(data))
	out := make(map[string][]byte)
	// skipped holds the names of the files left out, once some are, and
	// runtime is the runtime of the manifest read last, once one was read.
	var skipped map[string]bool
	runtime, probed := "", false
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, false, err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if !validFilePath(hdr.Name) {
			return nil, false, fmt.Errorf("invalid file path %q", hdr.Name)
		}
		if skipped != nil && hdr.Name != "manifest.json" {
			skipped[hdr.Name] = true
			continue // the next header skips its content, and fails as reading it would
		}
		content, err := ReadFile(tr, hdr, len(data))
		if err != nil {
			return nil, false, err
		}
		out[hdr.Name] = content
		if hdr.Name == "manifest.json" && skip != nil {
			runtime, probed = runtimeOf(content), true
			if skipped == nil && skip(runtime) {
				skipped = map[string]bool{}
			}
		}
	}
	if !holds(out, skipped, "manifest.json") {
		return nil, false, fmt.Errorf("bundle missing manifest.json")
	}
	if !probed {
		runtime = peekRuntime(out)
	}
	if entry := entryFileForRuntime(runtime); !holds(out, skipped, entry) {
		return nil, false, fmt.Errorf("bundle missing %s", entry)
	}
	return out, skipped == nil, nil
}

// holds reports whether a bundle extracted into out, but for the files
// skipped, holds the file name.
func holds(out map[string][]byte, skipped map[string]bool, name string) bool {
	_, read := out[name]
	return read || skipped[name]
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
