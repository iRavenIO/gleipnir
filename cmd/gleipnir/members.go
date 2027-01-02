package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/gleipnir/internal/members"
)

const membersUsage = `usage: gleipnir members <what>

  key <file>                 makes the key of an administrator, for this machine only
  list                       shows the members
  word                       makes a word with which one cluster can join, within an hour
  confirm <id> --fingerprint <as printed at the cluster> [--address <host:port>] [--replaces <id>]
             [--tag key=value] [--no-vote]
  drain <id>                 the member finishes its runs and gets no new one
  resume <id>                the member gets runs again
  levels <id> [--level normal] [--level isolated] [--serve-below normal]
                             says which levels the member offers from now on, and whether a run that asks for a
                             machine of its own may run in an ordinary pod where the member has none
  gone <id>                  the member is refused from now on, for ever
  rekey <id> --fingerprint <as printed at the cluster>
                             gives the member the new key that it asks for, signed with its old one
  patience <duration>        says how long a member goes on without a leader, from 10m to 24h
  list-key                   shows the key of the installation that signs the list, for the trust file
  list-key <thumbprint>      names the key that signs the list from now on
  looked                     says that you looked at the members after the database was put back
  round                      begins a new round for the member that stands
  administrators <key> ...   names the public keys that may sign from now on

confirm --replaces, gone and round take --old-is-destroyed when nothing of the old cluster can run any more.

GLEIPNIR_URL         the address of the installation
GLEIPNIR_TOKEN_FILE  a file with a key that has the scope gleipnir.place.manage
GLEIPNIR_TRUST_FILE  the file with the keys that was made at the install
GLEIPNIR_KEY_FILE    the key of the administrator; beside it, in <file>.seen, stands the newest list that was seen here
`

const (
	destroyed = "the old cluster is destroyed"
	shared    = "runs share the kernel"
	looked    = "these are the members"
)

var errUsage = errors.New("usage")

// administrator is the command on the machine of an administrator. It believes the installation nothing that it can check:
// it replays the signed changes from its own file of keys, and computes the fingerprint from what it signs.
type administrator struct {
	env func(string) string
	in  io.Reader
	out io.Writer
	web *http.Client
}

func (a *administrator) run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errUsage
	}
	a.in = bufio.NewReader(a.in)
	what, args := args[0], args[1:]
	f := flag.NewFlagSet(what, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	var o options
	switch what {
	case "confirm":
		f.StringVar(&o.fingerprint, "fingerprint", "", "")
		f.StringVar(&o.address, "address", "", "")
		f.StringVar(&o.replaces, "replaces", "", "")
		f.BoolVar(&o.noVote, "no-vote", false, "")
		f.BoolVar(&o.destroyed, "old-is-destroyed", false, "")
		f.Func("tag", "", func(t string) error { o.tags = append(o.tags, t); return nil })
	case "levels":
		f.Func("level", "", func(l string) error { o.levels = append(o.levels, l); return nil })
		f.StringVar(&o.serveBelow, "serve-below", "", "")
	case "rekey":
		f.StringVar(&o.fingerprint, "fingerprint", "", "")
	case "gone", "round":
		f.BoolVar(&o.destroyed, "old-is-destroyed", false, "")
	}
	// The id comes first, and the options after it.
	names := 0
	for names < len(args) && !strings.HasPrefix(args[names], "-") {
		names++
	}
	o.names = args[:names]
	if f.Parse(args[names:]) != nil || f.NArg() > 0 {
		return errUsage
	}
	want := map[string]int{"key": 1, "list": 0, "word": 0, "confirm": 1, "drain": 1, "resume": 1, "levels": 1, "gone": 1, "round": 0, "rekey": 1, "patience": 1, "looked": 0}
	if what == "list-key" && names < 2 {
		want[what] = names
	}
	if n, known := want[what]; what != "administrators" && (!known || n != names) || what == "administrators" && names == 0 {
		return errUsage
	}
	switch what {
	case "key":
		return a.makeKey(o.names[0])
	case "word":
		return a.word(ctx)
	case "list-key":
		if names == 0 {
			return a.listKey(ctx)
		}
	}
	return a.change(ctx, what, o)
}

type options struct {
	names                          []string
	fingerprint, replaces, address string
	serveBelow                     string
	noVote, destroyed              bool
	tags, levels                   []string
}

func (a *administrator) makeKey(file string) error {
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	b, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return errors.New("the file cannot be made, or it is there already")
	}
	if err := errors.Join(pem.Encode(f, &pem.Block{Type: "PRIVATE KEY", Bytes: b}), f.Close()); err != nil {
		return err
	}
	_, err = fmt.Fprintf(a.out, "The key is in %s. Keep it on this machine. Its public half:\n%s\n", file, base64.StdEncoding.EncodeToString(public))
	return err
}

func (a *administrator) key() (ed25519.PrivateKey, error) {
	file := a.env("GLEIPNIR_KEY_FILE")
	info, err := os.Stat(file)
	if err != nil {
		return nil, errors.New("GLEIPNIR_KEY_FILE cannot be read")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("GLEIPNIR_KEY_FILE can be read by others: chmod 600")
	}
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, errors.New("GLEIPNIR_KEY_FILE cannot be read")
	}
	block, _ := pem.Decode(b)
	if block == nil {
		return nil, errors.New("GLEIPNIR_KEY_FILE holds no key")
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	key, ok := k.(ed25519.PrivateKey)
	if err != nil || !ok {
		return nil, errors.New("GLEIPNIR_KEY_FILE holds no key of an administrator")
	}
	return key, nil
}

// row is what the installation says of a member.
type row struct {
	ID        string        `json:"id"`
	Kind      string        `json:"kind"`
	State     members.State `json:"state"`
	Address   string        `json:"address"`
	PublicKey string        `json:"public_key"`
	CorePin   []string      `json:"core_pin"`
	Version   string        `json:"version"`
	LastCall  *string       `json:"last_call"`
	// NextKey is the key that the member asks for.
	NextKey          *string `json:"next_key"`
	NextKeySignature *string `json:"next_key_signature"`
}

func (a *administrator) change(ctx context.Context, what string, o options) error {
	trust, err := members.ReadTrust(a.env("GLEIPNIR_TRUST_FILE"))
	if err != nil {
		return err
	}
	var now struct {
		Members []row            `json:"members"`
		Changes []members.Signed `json:"changes"`
	}
	if err := a.call(ctx, "GET", "/gleipnir/v1/members", nil, &now); err != nil {
		return err
	}
	list, err := trust.Replay(now.Changes)
	if err != nil {
		return fmt.Errorf("the installation shows changes that are not right, so nothing is signed: %w", err)
	}
	if err := a.passes(trust, now.Changes, list); err != nil {
		return err
	}
	if what == "list" {
		return a.show(now.Members, list)
	}
	c := members.Change{Installation: trust.Installation, Version: list.Version + 1, Members: []members.Entry{}, OldIsDestroyed: o.destroyed}
	id := ""
	switch what {
	case "confirm":
		id = o.names[0]
		i := slices.IndexFunc(now.Members, func(m row) bool { return m.ID == id })
		if _, there := list.Members[id]; there || i < 0 {
			return errors.New("no member with this id waits to be confirmed")
		}
		m := now.Members[i]
		e := members.Entry{ID: id, State: members.Active, PublicKey: m.PublicKey, CorePin: members.Pin(m.CorePin), Address: m.Address,
			Vote: !o.noVote, Tags: append([]string{}, o.tags...)}
		if o.fingerprint != trust.Fingerprint(e.PublicKey, e.CorePin) {
			return errors.New("the fingerprint is not the one of this member. Either it was not copied whole, or somebody stands between the cluster and the installation. Nothing was signed")
		}
		if o.address != e.Address {
			return fmt.Errorf("the installation says that the address of this member is %q. If that is right, add --address with it. Nothing was signed", e.Address)
		}
		c.Members = append(c.Members, e)
		if o.replaces != "" {
			old, err := standing(list, o.replaces)
			if err != nil {
				return err
			}
			c.Members = append(c.Members, leave(old))
		}
	case "gone":
		id = o.names[0]
		if e, there := list.Members[id]; there {
			c.Members = append(c.Members, leave(e))
			break
		}
		i := slices.IndexFunc(now.Members, func(m row) bool { return m.ID == id })
		if i < 0 {
			return errors.New("there is no member with this id")
		}
		m := now.Members[i]
		if err := a.typed(fmt.Sprintf("This member was never confirmed. Its fingerprint is %s, and its address %q.\nIf that is the fingerprint of a cluster that you still want, stop: its key could never be used again.",
			trust.Fingerprint(m.PublicKey, m.CorePin), m.Address), id); err != nil {
			return err
		}
		c.Members = append(c.Members, members.Entry{ID: id, State: members.Gone, PublicKey: m.PublicKey, CorePin: members.Pin(m.CorePin),
			Address: m.Address, Tags: []string{}})
	case "drain", "resume":
		id = o.names[0]
		e, err := standing(list, id)
		if err != nil {
			return err
		}
		e.State = map[string]members.State{"drain": members.Draining, "resume": members.Active}[what]
		c.Members = append(c.Members, e)
	case "levels":
		id = o.names[0]
		e, err := standing(list, id)
		if err != nil {
			return err
		}
		if o.serveBelow != "" && e.ServeBelow == "" {
			if err := a.typed("Runs that ask for a machine of their own will share the kernel of a node with others at this member, unless they refuse that.", shared); err != nil {
				return err
			}
		}
		e.Levels, e.ServeBelow = o.levels, o.serveBelow
		c.Members = append(c.Members, e)
	case "round":
		if list.Voter == "" {
			return errors.New("no member has the vote")
		}
		id, c.NewRound = list.Voter, true
	case "administrators":
		c.Administrators = o.names
	case "rekey":
		id = o.names[0]
		e, err := standing(list, id)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(now.Members, func(m row) bool { return m.ID == id })
		if i < 0 || now.Members[i].NextKey == nil || now.Members[i].NextKeySignature == nil {
			return errors.New("this member asks for no new key")
		}
		e.PublicKey, e.KeySignature = *now.Members[i].NextKey, *now.Members[i].NextKeySignature
		if o.fingerprint != trust.Fingerprint(e.PublicKey, e.CorePin) {
			return errors.New("the fingerprint is not the one of the new key. Either it was not copied whole, or somebody stands between the cluster and the installation. Nothing was signed")
		}
		c.Members = append(c.Members, e)
	case "patience":
		d, err := time.ParseDuration(o.names[0])
		if err != nil || d%time.Second != 0 {
			return errUsage
		}
		c.Patience = int64(d / time.Second)
	case "list-key":
		c.ListKey = o.names[0]
	case "looked":
		if err := a.show(now.Members, list); err != nil {
			return err
		}
		if err := a.typed("These are the members. Make the changes that came after the backup first, and begin with gone.", looked); err != nil {
			return err
		}
		c.Looked = true
	}
	if c.Round, err = list.RoundAfter(c); err != nil {
		return err
	}
	if o.destroyed {
		if err := a.typed("Runs of the old cluster end at once and may be started again. If it still runs, work happens twice.", destroyed); err != nil {
			return err
		}
	}
	key, err := a.key()
	if err != nil {
		return err
	}
	signed, err := members.Sign(c, key)
	if err != nil {
		return err
	}
	next, err := list.Next(signed)
	if err != nil {
		return err
	}
	path := "/gleipnir/v1/members"
	if id != "" {
		path += "/" + url.PathEscape(id)
	}
	var out struct {
		Version, Round int64
	}
	if err := a.call(ctx, "PATCH", path, signed, &out); err != nil {
		return fmt.Errorf("%w\nThe change was signed and sent, so it may count already or later. Look at `gleipnir members list` before you sign anything else", err)
	}
	if _, err := fmt.Fprintf(a.out, "Done. Version %d of the members, round %d.\n", next.Version, next.Round); err != nil {
		return err
	}
	if c.Administrators != nil {
		if _, err := fmt.Fprintf(a.out, "Until this stands in every copy of the trust file, a key that was taken away is not safe to lose:\n  %s\n", point(next)); err != nil {
			return err
		}
	}
	return a.remember(trust, next)
}

// point is the checkpoint of a list, as it stands in the trust file.
func point(l members.List) string {
	return fmt.Sprintf(`"checkpoint":{"version":%d,"digest":%q}`, l.Version, l.Digest)
}

// seen is the newest list that this machine saw. An installation that shows an older one, or another, is not believed.
type seen struct {
	Installation string `json:"installation"`
	members.Checkpoint
}

func (a *administrator) passes(trust *members.Trust, changes []members.Signed, l members.List) error {
	b, err := os.ReadFile(a.env("GLEIPNIR_KEY_FILE") + ".seen")
	if errors.Is(err, os.ErrNotExist) {
		return a.remember(trust, l)
	}
	var s seen
	if err != nil || json.Unmarshal(b, &s) != nil {
		return errors.New("the file with the newest list that was seen, beside GLEIPNIR_KEY_FILE, cannot be read")
	}
	if s.Installation != trust.Installation {
		return errors.New("GLEIPNIR_KEY_FILE was used for another installation. Make a key for each")
	}
	if s.Version > 0 {
		known := *trust
		known.Checkpoint = &s.Checkpoint
		if _, err := known.Replay(changes); err != nil {
			return fmt.Errorf("the installation shows fewer or other changes than this machine has seen, so nothing is signed. Its database was put back, or somebody wrote into it. The README says how to go on, under \"After a restore\"\nseen here: %s\nshown now: %s",
				point(members.List{Version: s.Version, Digest: s.Digest}), point(l))
		}
	}
	return a.remember(trust, l)
}

// remember writes the newest list in one step, so that a stop in between leaves the one before.
func (a *administrator) remember(trust *members.Trust, l members.List) error {
	file := a.env("GLEIPNIR_KEY_FILE")
	if file == "" {
		return nil
	}
	b, err := json.Marshal(seen{trust.Installation, members.Checkpoint{Version: l.Version, Digest: l.Digest}})
	if err != nil {
		return err
	}
	err = os.WriteFile(file+".seen.new", b, 0o600)
	if err == nil {
		err = os.Rename(file+".seen.new", file+".seen")
	}
	if err != nil {
		return errors.New("the newest list cannot be kept beside GLEIPNIR_KEY_FILE")
	}
	return nil
}

func standing(l members.List, id string) (members.Entry, error) {
	e, ok := l.Confirmed(id)
	if !ok {
		return e, errors.New("no confirmed member has the id " + id)
	}
	return e, nil
}

func leave(e members.Entry) members.Entry {
	e.State, e.Vote = members.Gone, false
	return e
}

// typed asks for a sentence in full, since what follows cannot be taken back.
func (a *administrator) typed(why, sentence string) error {
	if _, err := fmt.Fprintf(a.out, "%s\nType %q to go on: ", why, sentence); err != nil {
		return err
	}
	line, err := bufio.NewReader(a.in).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if strings.TrimSpace(line) != sentence {
		return errors.New("nothing was signed")
	}
	return nil
}

func (a *administrator) show(rows []row, l members.List) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Version %d, round %d\n", l.Version, l.Round)
	if l.Version > 0 {
		fmt.Fprintf(&b, "%s\n", point(l))
	}
	for _, m := range rows {
		state, note := string(m.State), ""
		if e, there := l.Members[m.ID]; there {
			state = string(e.State)
			if e.Vote {
				note = ", has the vote"
			}
			note += ", offers " + strings.Join(e.Offers(), " and ")
			if e.ServeBelow != "" {
				note += ", serves isolated runs at " + e.ServeBelow
			}
		} else if m.Kind == "cluster" && m.State != members.Pending {
			state, note = "not signed", ", though the installation says "+string(m.State)
		}
		if m.NextKey != nil {
			note += ", asks for a new key"
		}
		last := "never"
		if m.LastCall != nil {
			last = *m.LastCall
		}
		fmt.Fprintf(&b, "%s  %s%s, address %q, version %q, last call %s\n", m.ID, state, note, m.Address, m.Version, last)
	}
	_, err := io.WriteString(a.out, b.String())
	return err
}

// listKey shows the key that signs the list. It needs no trust file, since its answer belongs into that file.
func (a *administrator) listKey(ctx context.Context) error {
	var now struct {
		ListKey *string `json:"list_key"`
	}
	if err := a.call(ctx, "GET", "/gleipnir/v1/members", nil, &now); err != nil {
		return err
	}
	if now.ListKey == nil || !members.ListKeyAllowed(*now.ListKey) {
		return errors.New("the installation has made no key for the list yet. The service follow makes it when it starts")
	}
	_, err := fmt.Fprintf(a.out, "\"list_key\":%q\nCompare it with the line members.list_key in the log of the service follow.\n", *now.ListKey)
	return err
}

func (a *administrator) word(ctx context.Context) error {
	var out struct {
		Word      string `json:"word"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := a.call(ctx, "POST", "/gleipnir/v1/members/words", nil, &out); err != nil {
		return err
	}
	_, err := fmt.Fprintf(a.out, "%s\nGood for one cluster, until %s. It is not shown again.\n", out.Word, out.ExpiresAt)
	return err
}

func (a *administrator) call(ctx context.Context, method, path string, in, out any) error {
	base, err := installationAt(a.env("GLEIPNIR_URL"))
	if err != nil {
		return err
	}
	token, err := os.ReadFile(a.env("GLEIPNIR_TOKEN_FILE"))
	if err != nil {
		return errors.New("GLEIPNIR_TOKEN_FILE cannot be read")
	}
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return err
	}
	r.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	res, err := a.web.Do(r)
	if err != nil {
		return errors.New("the installation does not answer")
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(res.Body, 64<<20))
	if err != nil {
		return errors.New("the installation does not answer")
	}
	if res.StatusCode >= 300 {
		var e struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(b, &e)
		return fmt.Errorf("the installation refuses: %d %s %s", res.StatusCode, e.Error.Code, e.Error.Message)
	}
	return json.Unmarshal(b, out)
}
