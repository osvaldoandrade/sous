package python

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// The bridge between the runner and an interpreter carries frames: the length
// of a payload, four bytes in network order, then the payload, one JSON
// document. The interpreter writes its frames on one pipe and reads the
// runner's on another (see bridge.go).
const frameHeaderBytes = 4

// maxFrameBytes is the largest frame the runner reads from an interpreter.
// It holds a value of the key-value store at its limit, a request body or an
// answer, and bounds what one interpreter makes the runner hold at once.
const maxFrameBytes = 8 << 20

// writtenWhole is the size up to which a frame goes out in one write, header
// and payload together; a larger payload is written after its header.
const writtenWhole = 64 << 10

// readBuffer is what the reader of an interpreter's frames reads ahead.
const readBuffer = 64 << 10

// maxWrittenBytes is the largest payload the runner writes: far more than any
// request or answer takes, and within the four bytes of a header.
const maxWrittenBytes = 1 << 30

var (
	// errFrameTooLarge is a frame that announces more bytes than its reader
	// takes.
	errFrameTooLarge = errors.New("the frame is larger than the bridge carries")
	// errFrameCut is a bridge that ended in the middle of a frame.
	errFrameCut = errors.New("the bridge ended in the middle of a frame")
)

// writeFrame writes payload to w as one frame.
func writeFrame(w io.Writer, payload []byte) error {
	n := len(payload)
	if n > maxWrittenBytes {
		return fmt.Errorf("%w: %d bytes", errFrameTooLarge, n)
	}
	header := binary.BigEndian.AppendUint32(make([]byte, 0, frameHeaderBytes+min(n, writtenWhole)), uint32(n))
	if n <= writtenWhole {
		_, err := w.Write(append(header, payload...))
		return err
	}
	if _, err := w.Write(header); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// frameReader reads the frames of one direction of the bridge.
type frameReader struct {
	r *bufio.Reader
	// limit is the largest payload it reads.
	limit uint32
}

// newFrameReader reads frames of at most limit bytes from r.
func newFrameReader(r io.Reader, limit uint32) *frameReader {
	return &frameReader{r: bufio.NewReaderSize(r, readBuffer), limit: limit}
}

// next returns the payload of the next frame. It fails with io.EOF when the
// bridge ended between two frames, with errFrameCut when it ended inside
// one, with errFrameTooLarge, before reading its payload, for a frame over
// the limit, and with the error of the reader otherwise.
func (f *frameReader) next() ([]byte, error) {
	var header [frameHeaderBytes]byte
	if _, err := io.ReadFull(f.r, header[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, errFrameCut
		}
		return nil, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n > f.limit {
		return nil, fmt.Errorf("%w: %d bytes, at most %d", errFrameTooLarge, n, f.limit)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(f.r, payload); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, errFrameCut
		}
		return nil, err
	}
	return payload, nil
}
