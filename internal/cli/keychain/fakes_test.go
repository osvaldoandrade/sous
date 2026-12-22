package keychain

import (
	"context"
	"os/exec"
	"strings"
	"sync"
)

// fakeTool stands for the program of a keychain: it keeps items in memory,
// records every command it is given, and answers as the real program does.
type fakeTool struct {
	mu    sync.Mutex
	items map[string]string
	seen  []Command
	// fail answers the operation (add, find, delete; store, lookup, clear)
	// with this output instead.
	fail map[string]Output
	// missing makes the program absent, as exec reports it.
	missing bool
	// mangle changes what an add or a store keeps.
	mangle func(string) string
}

func newFakeTool() *fakeTool {
	return &fakeTool{items: map[string]string{}, fail: map[string]Output{}}
}

// commands returns the commands the fake was given.
func (f *fakeTool) commands() []Command {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Command(nil), f.seen...)
}

func (f *fakeTool) item(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.items[key]
	return v, ok
}

func (f *fakeTool) record(c Command, program string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen = append(f.seen, Command{Path: c.Path, Args: append([]string(nil), c.Args...), Stdin: append([]byte(nil), c.Stdin...)})
	if f.missing {
		return false, &exec.Error{Name: program, Err: exec.ErrNotFound}
	}
	return c.Path == program, nil
}

func (f *fakeTool) keep(key, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mangle != nil {
		value = f.mangle(value)
	}
	f.items[key] = value
}

func (f *fakeTool) forget(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.items[key]
	delete(f.items, key)
	return ok
}

func (f *fakeTool) failure(op string) (Output, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out, ok := f.fail[op]
	return out, ok
}

// option returns the value of the flag name in args.
func option(args []string, name string) string {
	for i, a := range args {
		if a == name && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

// fakeSecurity is /usr/bin/security: add-generic-password in interactive
// mode, find-generic-password and delete-generic-password.
type fakeSecurity struct{ *fakeTool }

const notFoundOnMacOS = "security: SecKeychainSearchCopyNext: The specified item could not be found in the keychain.\n"

func (f fakeSecurity) Run(_ context.Context, c Command) (Output, error) {
	ok, err := f.record(c, securityPath)
	if err != nil || !ok || len(c.Args) == 0 {
		return Output{ExitCode: 127}, err
	}
	switch c.Args[0] {
	case "-i":
		for _, line := range strings.Split(strings.TrimSuffix(string(c.Stdin), "\n"), "\n") {
			words := strings.Fields(line)
			if len(words) == 0 || words[0] != "add-generic-password" || len(line)+1 > maxLine {
				return Output{ExitCode: 1, Stderr: []byte("security: unknown command \"" + line + "\"\n")}, nil
			}
			if out, failed := f.failure("add"); failed {
				return out, nil
			}
			f.keep(option(words, "-s")+"/"+option(words, "-a"), option(words, "-w"))
		}
		return Output{}, nil
	case "find-generic-password":
		if out, failed := f.failure("find"); failed {
			return out, nil
		}
		v, found := f.item(option(c.Args, "-s") + "/" + option(c.Args, "-a"))
		if !found {
			return Output{ExitCode: 44, Stderr: []byte(notFoundOnMacOS)}, nil
		}
		return Output{Stdout: []byte(v + "\n")}, nil
	case "delete-generic-password":
		if out, failed := f.failure("delete"); failed {
			return out, nil
		}
		if !f.forget(option(c.Args, "-s") + "/" + option(c.Args, "-a")) {
			return Output{ExitCode: 44, Stderr: []byte(notFoundOnMacOS)}, nil
		}
		return Output{Stdout: []byte("password has been deleted.\n")}, nil
	}
	return Output{ExitCode: 2}, nil
}

// fakeSecretTool is secret-tool of libsecret: store, lookup and clear.
type fakeSecretTool struct{ *fakeTool }

// attributes returns the key of the item that the attribute pairs of args
// name, after the flags.
func attributes(args []string) string {
	var pairs []string
	for i := 0; i < len(args); i++ {
		if strings.HasPrefix(args[i], "--") {
			if !strings.Contains(args[i], "=") {
				i++
			}
			continue
		}
		pairs = append(pairs, args[i])
	}
	return strings.Join(pairs, " ")
}

func (f fakeSecretTool) Run(_ context.Context, c Command) (Output, error) {
	ok, err := f.record(c, secretToolProgram)
	if err != nil || !ok || len(c.Args) == 0 {
		return Output{ExitCode: 127}, err
	}
	op := c.Args[0]
	if out, failed := f.failure(op); failed {
		return out, nil
	}
	key := attributes(c.Args[1:])
	switch op {
	case "store":
		f.keep(key, string(c.Stdin))
		return Output{}, nil
	case "lookup":
		v, found := f.item(key)
		if !found {
			return Output{ExitCode: 1}, nil
		}
		return Output{Stdout: []byte(v)}, nil
	case "clear":
		f.forget(key)
		return Output{}, nil
	}
	return Output{ExitCode: 2}, nil
}
