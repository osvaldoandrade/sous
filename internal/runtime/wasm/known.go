package wasm

import (
	"bytes"
	"hash/maphash"
	"slices"
	"sync"
)

// The sample of the bytes of a module by which knownModules tells modules
// apart before it compares them: all of them up to sampleWholeBytes, and
// beyond that sampleWindows windows of sampleWindowBytes, spread from the
// first byte to the last.
const (
	sampleWholeBytes  = 4 << 10
	sampleWindows     = 8
	sampleWindowBytes = 64
)

// fingerprint is the length of the bytes of a module and a hash of their
// sample. Modules with different fingerprints differ; modules with the same
// one may still differ anywhere outside the sample.
type fingerprint struct {
	size   int
	sample uint64
}

// knownModules finds, among the modules a runner keeps compiled, the one
// compiled from given bytes without hashing all of them, as a digest of the
// bytes would: by their fingerprint, and then byte for byte against the bytes
// each module was compiled from (shared.source). Only bytes equal to those a
// module was compiled from find it.
type knownModules struct {
	seed maphash.Seed

	mu sync.Mutex
	// byPrint holds the modules by the fingerprint of their bytes. A slice
	// in it is never changed in place, so that it can be read outside the
	// lock.
	byPrint map[fingerprint][]*shared
}

func newKnownModules() *knownModules {
	return &knownModules{seed: maphash.MakeSeed(), byPrint: map[fingerprint][]*shared{}}
}

// print returns the fingerprint of moduleBytes.
func (k *knownModules) print(moduleBytes []byte) fingerprint {
	var h maphash.Hash
	h.SetSeed(k.seed)
	if len(moduleBytes) <= sampleWholeBytes {
		_, _ = h.Write(moduleBytes)
		return fingerprint{size: len(moduleBytes), sample: h.Sum64()}
	}
	last := len(moduleBytes) - sampleWindowBytes
	for i := range sampleWindows {
		at := last * i / (sampleWindows - 1)
		_, _ = h.Write(moduleBytes[at : at+sampleWindowBytes])
	}
	return fingerprint{size: len(moduleBytes), sample: h.Sum64()}
}

// find returns the module compiled from moduleBytes, whose fingerprint is
// sample, or nil when no module known was.
func (k *knownModules) find(sample fingerprint, moduleBytes []byte) *shared {
	k.mu.Lock()
	candidates := k.byPrint[sample]
	k.mu.Unlock()
	for _, module := range candidates {
		if bytes.Equal(module.source, moduleBytes) {
			return module
		}
	}
	return nil
}

// add makes module known.
func (k *knownModules) add(module *shared) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.byPrint[module.print] = append(slices.Clip(k.byPrint[module.print]), module)
}

// forget makes module unknown, once the cache let go of it.
func (k *knownModules) forget(module *shared) {
	k.mu.Lock()
	defer k.mu.Unlock()
	rest := slices.DeleteFunc(slices.Clone(k.byPrint[module.print]), func(m *shared) bool { return m == module })
	if len(rest) == 0 {
		delete(k.byPrint, module.print)
		return
	}
	k.byPrint[module.print] = rest
}
