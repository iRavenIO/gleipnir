//go:build fakeplace && !linux

package fake

// killMarked does nothing: only Linux shows the environment of a process. Here a process that left the group stays.
func killMarked(string) {}
