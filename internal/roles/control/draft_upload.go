package control

import (
	"archive/tar"
	"compress/gzip"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/invoke"
)

// The media types of a draft upload besides the JSON of UploadDraftRequest:
// a .tar.gz of the bundle, or a .tar.
const (
	mediaGzip  = "application/gzip"
	mediaXGzip = "application/x-gzip"
	mediaTar   = "application/x-tar"
)

const (
	// minUploadRate is the slowest, in bytes per second, a client is taken to
	// send a draft: an upload may take the read timeout plus the time the
	// largest body takes at this rate.
	minUploadRate = 128 << 10
	// uploadSlack is what a body may hold besides the bytes of its files: the
	// paths, quotes and spaces of JSON, or the headers and padding of tar.
	uploadSlack = 1 << 20
)

// errUnpackedTooLarge is a compressed archive that unpacks to more than any
// bundle within the cap would.
var errUnpackedTooLarge = errors.New("the archive unpacks to more than the bundle cap allows")

// readDraftFiles reads the files of a draft from the body of an upload, each
// in base64 by its path, as UploadDraft takes them. With the Content-Type
// application/gzip (or application/x-gzip) the body is a .tar.gz of the
// bundle, with application/x-tar a .tar; otherwise it is the JSON of
// UploadDraftRequest. A body larger than the bundle cap allows is
// CS_BUNDLE_TOO_LARGE, one that cannot be read CS_VALIDATION_FAILED.
func (s *server) readDraftFiles(w http.ResponseWriter, r *http.Request) (map[string]string, error) {
	maxBundle := s.cfg.CSControl.Limits.MaxBundleBytes
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	switch mediaType {
	case mediaGzip, mediaXGzip, mediaTar:
		s.allowUpload(w, r, maxBundle)
		body := http.MaxBytesReader(w, r.Body, int64(maxBundle))
		defer func() { _ = body.Close() }()
		return readArchive(body, mediaType != mediaTar, maxBundle)
	default:
		maxJSON := base64.StdEncoding.EncodedLen(maxBundle) + uploadSlack
		s.allowUpload(w, r, maxJSON)
		r.Body = http.MaxBytesReader(w, r.Body, int64(maxJSON))
		var req api.UploadDraftRequest
		if err := httpx.ReadJSON(r, &req); err != nil {
			return nil, uploadFailure("invalid request body", err)
		}
		return req.Files, nil
	}
}

// allowUpload gives the body of an upload of up to maxBody bytes the time it
// takes at minUploadRate, besides the server's read timeout, and the answer
// the write timeout after that.
func (s *server) allowUpload(w http.ResponseWriter, r *http.Request, maxBody int) {
	timeouts := s.cfg.ControlTimeouts()
	deadline := time.Now().Add(timeouts.Read + time.Duration(maxBody/minUploadRate)*time.Second)
	err := http.NewResponseController(w).SetReadDeadline(deadline)
	if err == nil {
		err = invoke.ExtendWriteDeadline(w, deadline, timeouts.Write)
	}
	if err != nil && s.logger != nil {
		s.logger.Warn(r.Context(), "a large upload may be cut at the read or write timeout: "+err.Error())
	}
}

// readArchive reads the regular files of a tar stream, gzipped when zipped,
// by their paths in base64. The files may hold maxBundle bytes in all.
func readArchive(body io.Reader, zipped bool, maxBundle int) (map[string]string, error) {
	if !zipped {
		return readTar(body, maxBundle)
	}
	unzipped, err := gzip.NewReader(body)
	if err != nil {
		return nil, uploadFailure("the body is not gzip", err)
	}
	// Headers and padding make a tar larger than its files, but not twice as
	// large as a bundle within the cap.
	stream := &capped{r: unzipped, left: 2*int64(maxBundle) + uploadSlack}
	files, err := readTar(stream, maxBundle)
	if err != nil {
		return nil, err
	}
	// What follows the end of the tar is read too, so that gzip checks the
	// whole stream against its checksum.
	if _, err := io.Copy(io.Discard, stream); err != nil {
		return nil, uploadFailure("the body is not gzip", err)
	}
	return files, nil
}

// readTar reads the regular files of a tar stream by their paths in base64.
// Directories are skipped, and a leading "./" is taken off each path;
// UploadDraft checks what remains.
func readTar(body io.Reader, maxBundle int) (map[string]string, error) {
	files := map[string]string{}
	total := 0
	tr := tar.NewReader(body)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return files, nil
		}
		if err != nil {
			return nil, uploadFailure("the body is not a tar archive", err)
		}
		name, keep, err := archiveEntry(hdr, files)
		if err != nil {
			return nil, err
		}
		if !keep {
			continue
		}
		if hdr.Size > int64(maxBundle-total) {
			return nil, cserrors.New(cserrors.CSBundleTooLarge, "bundle too large")
		}
		content, err := io.ReadAll(tr)
		if err != nil {
			return nil, uploadFailure("the body is not a tar archive", err)
		}
		total += len(content)
		files[name] = base64.StdEncoding.EncodeToString(content)
	}
}

// archiveEntry returns the path in the bundle of an entry of an archive, and
// whether it is a file to keep. Only files and directories may be in it, and
// a path at most once.
func archiveEntry(hdr *tar.Header, files map[string]string) (string, bool, error) {
	name := hdr.Name
	for strings.HasPrefix(name, "./") {
		name = strings.TrimPrefix(name, "./")
	}
	switch hdr.Typeflag {
	case tar.TypeDir, tar.TypeXGlobalHeader:
		return "", false, nil
	case tar.TypeReg:
	default:
		return "", false, cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("the archive may hold files and directories only, and %q is neither", hdr.Name))
	}
	if _, twice := files[name]; twice {
		return "", false, cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("the archive holds %q twice", name))
	}
	return name, true, nil
}

// uploadFailure is the error of a body that could not be read: too large, or
// not what its Content-Type says.
func uploadFailure(message string, err error) error {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) || errors.Is(err, errUnpackedTooLarge) {
		return cserrors.Wrap(cserrors.CSBundleTooLarge, "bundle too large", err)
	}
	return cserrors.Wrap(cserrors.CSValidationFailed, message, err)
}

// capped reads from r until left bytes were read, and then fails with
// errUnpackedTooLarge.
type capped struct {
	r    io.Reader
	left int64
}

func (c *capped) Read(p []byte) (int, error) {
	if c.left <= 0 {
		return 0, errUnpackedTooLarge
	}
	if int64(len(p)) > c.left {
		p = p[:c.left]
	}
	n, err := c.r.Read(p)
	c.left -= int64(n)
	return n, err
}
