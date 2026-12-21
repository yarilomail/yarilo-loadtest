package jmapdrv

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// op is one JMAP operation the profile can weight: what a mail client does
// with an account once it has opened it.
type op string

const (
	// opRead lists the mailboxes and the newest messages.
	opRead op = "read"
	// opChanges polls for what changed since the client's last state.
	opChanges op = "changes"
	// opFlag toggles $seen on one message.
	opFlag op = "flag"
	// opMove moves one message between INBOX and the Load folder.
	opMove op = "move"
	// opImport uploads a generated message and imports it into INBOX.
	opImport op = "import"
	// opDestroy removes one message.
	opDestroy op = "destroy"
)

// Profile weights the operations. As for the IMAP driver these are relative
// weights, not percentages that must total 100, and zero means never.
type Profile struct {
	Read    int
	Changes int
	Flag    int
	Move    int
	Import  int
	Destroy int
}

// DefaultProfile is the read path alone, the driver as it was before it had a
// mix: a run that names no profile measures what it measured before.
func DefaultProfile() Profile { return Profile{Read: 1} }

// writes reports whether the profile changes the mailbox, which is what needs
// the Load folder and the message count kept near the target.
func (p Profile) writes() bool {
	return p.Flag > 0 || p.Move > 0 || p.Import > 0 || p.Destroy > 0
}

type weighted struct {
	op     op
	weight int
}

// weights renders the profile as a stable, ordered list, so two runs with one
// profile issue the same sequence of operations.
func (p Profile) weights() []weighted {
	all := []weighted{
		{opRead, p.Read}, {opChanges, p.Changes}, {opFlag, p.Flag},
		{opMove, p.Move}, {opImport, p.Import}, {opDestroy, p.Destroy},
	}
	out := all[:0]
	for _, w := range all {
		if w.weight > 0 {
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].op < out[j].op })
	return out
}

// pick maps a counter onto the weighted set: the nth choice of a profile is
// always the same operation.
func pick(ws []weighted, n uint64) op {
	sum := 0
	for _, w := range ws {
		sum += w.weight
	}
	if sum == 0 {
		return opRead
	}
	slot := int(n % uint64(sum))
	for _, w := range ws {
		if slot < w.weight {
			return w.op
		}
		slot -= w.weight
	}
	return ws[len(ws)-1].op
}

// ParseProfile reads a weight list like "read=40,changes=25,flag=15". An empty
// string is DefaultProfile.
func ParseProfile(spec string) (Profile, error) {
	if strings.TrimSpace(spec) == "" {
		return DefaultProfile(), nil
	}
	p := Profile{}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, value, ok := strings.Cut(part, "=")
		if !ok {
			return p, fmt.Errorf("jmap profile: %q is not name=weight", part)
		}
		n, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || n < 0 {
			return p, fmt.Errorf("jmap profile: %q has no usable weight", part)
		}
		switch op(strings.ToLower(strings.TrimSpace(name))) {
		case opRead:
			p.Read = n
		case opChanges:
			p.Changes = n
		case opFlag:
			p.Flag = n
		case opMove:
			p.Move = n
		case opImport:
			p.Import = n
		case opDestroy:
			p.Destroy = n
		default:
			return p, fmt.Errorf("jmap profile: unknown operation %q (read, changes, flag, move, import, destroy)", name)
		}
	}
	if len(p.weights()) == 0 {
		return p, fmt.Errorf("jmap profile: %q gives no operation a weight", spec)
	}
	return p, nil
}
