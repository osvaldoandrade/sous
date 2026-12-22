//go:build unix && !linux

package worker

// preferAsVictim does nothing here: it is a setting of the Linux kernel.
func preferAsVictim() {}

// Protect does nothing here: other systems have no /proc to look into a
// process through.
func Protect() {}
