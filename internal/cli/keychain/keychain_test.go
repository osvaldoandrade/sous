package keychain

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// secret looks like the credential of a profile: JSON, with quotes and a
// space, as long as an API key with an access token.
const secret = `{"api_key":"tk_live secret","token":"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhcGlrZXk6MSJ9.c2ln","token_expires_at":1797559819}`

// platforms are the systems with a keychain, each with the fake of its
// program.
func platforms() []struct {
	goos string
	tool func() (*fakeTool, Runner)
} {
	return []struct {
		goos string
		tool func() (*fakeTool, Runner)
	}{
		{"darwin", func() (*fakeTool, Runner) { f := newFakeTool(); return f, fakeSecurity{f} }},
		{"linux", func() (*fakeTool, Runner) { f := newFakeTool(); return f, fakeSecretTool{f} }},
	}
}

func TestSetGetDelete(t *testing.T) {
	for _, p := range platforms() {
		t.Run(p.goos, func(t *testing.T) {
			ctx := context.Background()
			_, run := p.tool()
			k := New(p.goos, run)
			if _, found, err := k.Get(ctx, "prod"); found || err != nil {
				t.Fatalf("before any set: %v %v", found, err)
			}
			if err := k.Set(ctx, "prod", secret); err != nil {
				t.Fatal(err)
			}
			if err := k.Set(ctx, "dev", "other"); err != nil {
				t.Fatal(err)
			}
			if got, found, err := k.Get(ctx, "prod"); got != secret || !found || err != nil {
				t.Fatalf("got %q %v %v", got, found, err)
			}
			// A second set replaces the first.
			if err := k.Set(ctx, "prod", secret+"2"); err != nil {
				t.Fatal(err)
			}
			if got, _, _ := k.Get(ctx, "prod"); got != secret+"2" {
				t.Fatalf("after a second set: %q", got)
			}
			if removed, err := k.Delete(ctx, "prod"); !removed || err != nil {
				t.Fatalf("delete: %v %v", removed, err)
			}
			if _, found, err := k.Get(ctx, "prod"); found || err != nil {
				t.Fatalf("after the delete: %v %v", found, err)
			}
			if removed, err := k.Delete(ctx, "prod"); removed || err != nil {
				t.Fatalf("a second delete: %v %v", removed, err)
			}
			if got, _, _ := k.Get(ctx, "dev"); got != "other" {
				t.Fatalf("the delete took another account: %q", got)
			}
		})
	}
}

// Any user of the machine reads the arguments of a process with ps: the
// secret goes to the program on its standard input only, in no form.
func TestTheSecretNeverTravelsInArguments(t *testing.T) {
	forms := []string{secret, base64.StdEncoding.EncodeToString([]byte(secret)), hex.EncodeToString([]byte(secret)), "tk_live"}
	for _, p := range platforms() {
		t.Run(p.goos, func(t *testing.T) {
			ctx := context.Background()
			fake, run := p.tool()
			k := New(p.goos, run)
			if err := k.Set(ctx, "prod", secret); err != nil {
				t.Fatal(err)
			}
			_, _, _ = k.Get(ctx, "prod")
			_, _ = k.Delete(ctx, "prod")
			commands := fake.commands()
			if len(commands) < 3 {
				t.Fatalf("%d commands", len(commands))
			}
			carried := false
			for _, c := range commands {
				for _, word := range append([]string{c.Path}, c.Args...) {
					for _, form := range forms {
						if strings.Contains(word, form) {
							t.Fatalf("%s %q carries the secret in its arguments", c.Path, c.Args)
						}
					}
				}
				carried = carried || strings.Contains(string(c.Stdin), forms[0]) || strings.Contains(string(c.Stdin), forms[1])
			}
			if !carried {
				t.Fatal("no command took the secret on its standard input")
			}
		})
	}
}

func TestTheCommandsOfEachPlatform(t *testing.T) {
	encoded := base64.StdEncoding.EncodeToString([]byte(secret))
	tests := []struct {
		goos string
		run  func() (*fakeTool, Runner)
		want []Command
	}{
		{"darwin", platforms()[0].tool, []Command{
			{Path: "/usr/bin/security", Args: []string{"-i"}, Stdin: []byte("add-generic-password -U -s sous -a prod -w " + encoded + "\n")},
			// The write is read back.
			{Path: "/usr/bin/security", Args: []string{"find-generic-password", "-s", "sous", "-a", "prod", "-w"}},
			{Path: "/usr/bin/security", Args: []string{"delete-generic-password", "-s", "sous", "-a", "prod"}},
		}},
		{"linux", platforms()[1].tool, []Command{
			{Path: "secret-tool", Args: []string{"store", "--label", "Sous CLI credential (prod)", "service", "sous", "account", "prod"}, Stdin: []byte(secret)},
			{Path: "secret-tool", Args: []string{"lookup", "service", "sous", "account", "prod"}},
			// secret-tool clear does not say whether it removed anything.
			{Path: "secret-tool", Args: []string{"lookup", "service", "sous", "account", "prod"}},
			{Path: "secret-tool", Args: []string{"clear", "service", "sous", "account", "prod"}},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.goos, func(t *testing.T) {
			ctx := context.Background()
			fake, run := tt.run()
			k := New(tt.goos, run)
			if err := k.Set(ctx, "prod", secret); err != nil {
				t.Fatal(err)
			}
			if _, err := k.Delete(ctx, "prod"); err != nil {
				t.Fatal(err)
			}
			got := fake.commands()
			for i := range got {
				if len(got[i].Stdin) == 0 {
					got[i].Stdin = nil
				}
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("commands\n%q\nwant\n%q", got, tt.want)
			}
		})
	}
}

// security -i reads a line of up to about 4 KiB as one command, and runs the
// rest of a longer line as another command: cs sends no line it would cut,
// and no account it would split.
func TestMacOSRefusesWhatSecurityWouldCut(t *testing.T) {
	tests := []struct {
		name, account, secret string
		want                  error
	}{
		{"a credential longer than a line", "prod", strings.Repeat("x", 3100), ErrTooLong},
		{"an account with a space", "my prod", secret, ErrAccount},
		{"an account with a quote", `pro"d`, secret, ErrAccount},
		{"an account that starts with a dash", "-prod", secret, ErrAccount},
		{"an empty account", "", secret, ErrAccount},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, run := platforms()[0].tool()
			err := New("darwin", run).Set(context.Background(), tt.account, tt.secret)
			if !errors.Is(err, tt.want) {
				t.Fatalf("got %v, want %v", err, tt.want)
			}
			if n := len(fake.commands()); n != 0 {
				t.Fatalf("%d commands ran", n)
			}
		})
	}
	// The longest credential that fits is kept whole.
	_, run := platforms()[0].tool()
	k := New("darwin", run)
	long := strings.Repeat("y", 3000)
	if err := k.Set(context.Background(), "prod", long); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := k.Get(context.Background(), "prod"); got != long {
		t.Fatalf("kept %d bytes", len(got))
	}
}

func TestSecretToolRefusesWhatItWouldCut(t *testing.T) {
	fake, run := platforms()[1].tool()
	if err := New("linux", run).Set(context.Background(), "prod", strings.Repeat("x", 8193)); !errors.Is(err, ErrTooLong) {
		t.Fatalf("got %v", err)
	}
	if n := len(fake.commands()); n != 0 {
		t.Fatalf("%d commands ran", n)
	}
}

func TestFailures(t *testing.T) {
	tests := []struct {
		name  string
		goos  string
		setup func(f *fakeTool)
		do    func(k *Keychain) error
		is    error
		want  string
	}{
		{"a locked macOS keychain", "darwin", func(f *fakeTool) {
			f.fail["add"] = Output{ExitCode: 36, Stderr: []byte("security: SecKeychainItemCreateFromContent (<default>): User interaction is not allowed.\n")}
		}, set, nil, "security exited 36: security: SecKeychainItemCreateFromContent (<default>): User interaction is not allowed."},
		{"a read that fails", "darwin", func(f *fakeTool) {
			f.fail["find"] = Output{ExitCode: 51, Stderr: []byte("security: no access\n")}
		}, get, nil, "security exited 51: security: no access"},
		{"no Secret Service", "linux", func(f *fakeTool) {
			f.fail["store"] = Output{ExitCode: 1, Stderr: []byte("secret-tool: Cannot autolaunch D-Bus without X11 $DISPLAY\n")}
		}, set, nil, "secret-tool exited 1: secret-tool: Cannot autolaunch D-Bus without X11 $DISPLAY"},
		{"a lookup that fails", "linux", func(f *fakeTool) {
			f.fail["lookup"] = Output{ExitCode: 1, Stderr: []byte("secret-tool: The name is not activatable\n")}
		}, get, nil, "secret-tool exited 1: secret-tool: The name is not activatable"},
		{"secret-tool missing", "linux", func(f *fakeTool) { f.missing = true }, set, ErrNoTool, "secret-tool is not installed"},
		{"a value the keychain did not keep", "darwin", func(f *fakeTool) { f.mangle = func(s string) string { return s[:len(s)/2] } }, set, ErrNotKept, "the macOS keychain did not keep"},
		{"an item cs did not write", "darwin", func(f *fakeTool) { f.items["sous/prod"] = "not base64 !" }, get, ErrForeignItem, "not one cs wrote"},
		{"windows", "windows", nil, set, ErrUnsupported, "windows"},
		{"windows reads", "windows", nil, get, ErrUnsupported, "windows"},
		{"windows deletes", "windows", nil, del, ErrUnsupported, "windows"},
		{"plan9", "plan9", nil, set, ErrUnsupported, "plan9"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeTool()
			if tt.setup != nil {
				tt.setup(fake)
			}
			var run Runner = fakeSecurity{fake}
			if tt.goos == "linux" {
				run = fakeSecretTool{fake}
			}
			err := tt.do(New(tt.goos, run))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want an error with %q", err, tt.want)
			}
			if tt.is != nil && !errors.Is(err, tt.is) {
				t.Fatalf("%v is not %v", err, tt.is)
			}
			if strings.Contains(err.Error(), "tk_live") {
				t.Fatalf("the error carries the secret: %v", err)
			}
			if errors.Is(tt.is, ErrNotKept) {
				if _, ok := fake.item("sous/prod"); ok {
					t.Fatal("the value the keychain changed is still there")
				}
			}
		})
	}
}

// What a program prints on standard error is shown, but never the secret
// it was given, whatever it echoes back.
func TestErrorsDoNotRepeatTheSecret(t *testing.T) {
	encoded := base64.StdEncoding.EncodeToString([]byte(secret))
	for _, echo := range []string{secret, encoded, encoded[10:60]} {
		fake := newFakeTool()
		fake.fail["add"] = Output{ExitCode: 1, Stderr: []byte(`security: unknown command "` + echo + `"`)}
		err := New("darwin", fakeSecurity{fake}).Set(context.Background(), "prod", secret)
		var toolErr *ToolError
		if !errors.As(err, &toolErr) || toolErr.Program != "security" || toolErr.ExitCode != 1 {
			t.Fatalf("got %v", err)
		}
		if strings.Contains(err.Error(), "tk_live") || strings.Contains(err.Error(), encoded[10:60]) {
			t.Fatalf("the error repeats the secret: %v", err)
		}
	}
}

func TestNames(t *testing.T) {
	tests := []struct{ goos, name, where string }{
		{"darwin", "the macOS keychain", "the macOS keychain (service sous, account prod)"},
		{"linux", "the Secret Service", "the Secret Service (secret-tool, service sous, account prod)"},
		{"windows", "the system keychain", "the system keychain (cs uses none on windows)"},
	}
	for _, tt := range tests {
		k := New(tt.goos, nil)
		if k.Name() != tt.name || k.Where("prod") != tt.where {
			t.Errorf("%s: %q %q", tt.goos, k.Name(), k.Where("prod"))
		}
	}
}

func set(k *Keychain) error { return k.Set(context.Background(), "prod", secret) }

func get(k *Keychain) error {
	_, _, err := k.Get(context.Background(), "prod")
	return err
}

func del(k *Keychain) error {
	_, err := k.Delete(context.Background(), "prod")
	return err
}
