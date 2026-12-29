package sievedrv

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// command is one ManageSieve operation the profile can weight.
type command string

const (
	cmdPut       command = "PUTSCRIPT"
	cmdGet       command = "GETSCRIPT"
	cmdList      command = "LISTSCRIPTS"
	cmdActivate  command = "SETACTIVE"
	cmdDelete    command = "DELETESCRIPT"
	cmdRename    command = "RENAMESCRIPT"
	cmdCheck     command = "CHECKSCRIPT"
	cmdHaveSpace command = "HAVESPACE"
	cmdNoop      command = "NOOP"
)

// Profile weights the commands relative to each other; zero turns one off.
type Profile struct {
	Put       int
	Get       int
	List      int
	Activate  int
	Delete    int
	Rename    int
	Check     int
	HaveSpace int
	Noop      int
}

// DefaultProfile is a user editing filters: scripts are read and listed more
// often than they are stored, and activated, renamed or deleted now and then.
func DefaultProfile() Profile {
	return Profile{Put: 20, Get: 30, List: 15, Activate: 10, Delete: 5, Rename: 5, Check: 5, HaveSpace: 5, Noop: 5}
}

// weights is the enabled commands in a fixed order, so two runs of one
// profile issue the same sequence.
func (p Profile) weights() []weighted {
	all := []weighted{
		{cmdPut, p.Put}, {cmdGet, p.Get}, {cmdList, p.List}, {cmdActivate, p.Activate},
		{cmdDelete, p.Delete}, {cmdRename, p.Rename},
		{cmdCheck, p.Check}, {cmdHaveSpace, p.HaveSpace}, {cmdNoop, p.Noop},
	}
	out := all[:0]
	for _, w := range all {
		if w.weight > 0 {
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].cmd < out[j].cmd })
	return out
}

type weighted struct {
	cmd    command
	weight int
}

// pick maps a counter onto the weighted set: the nth choice of a profile is
// always the same command.
func pick(ws []weighted, n uint64) command {
	sum := 0
	for _, w := range ws {
		sum += w.weight
	}
	if sum == 0 {
		return cmdNoop
	}
	slot := int(n % uint64(sum))
	for _, w := range ws {
		if slot < w.weight {
			return w.cmd
		}
		slot -= w.weight
	}
	return ws[len(ws)-1].cmd
}

// ParseProfile reads a weight list like "put=20,get=30". An empty string is
// the default mix.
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
			return p, fmt.Errorf("managesieve profile: %q is not name=weight", part)
		}
		n, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || n < 0 {
			return p, fmt.Errorf("managesieve profile: %q has no usable weight", part)
		}
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "put":
			p.Put = n
		case "get":
			p.Get = n
		case "list":
			p.List = n
		case "activate":
			p.Activate = n
		case "delete":
			p.Delete = n
		case "rename":
			p.Rename = n
		case "check":
			p.Check = n
		case "havespace":
			p.HaveSpace = n
		case "noop":
			p.Noop = n
		default:
			return p, fmt.Errorf("managesieve profile: unknown command %q", name)
		}
	}
	if p == (Profile{}) {
		return p, fmt.Errorf("managesieve profile: every weight is zero")
	}
	return p, nil
}
