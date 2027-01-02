package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/members"
)

// mostAnswer is how many bytes of an answer are read. The longest command is far below it.
const mostAnswer = 16 << 20

// Installation is the API that the controller calls. Nothing ever calls the controller.
type Installation struct {
	// Address is the base address of the installation, and Key the one that the member got when it joined.
	Address, Key string
	HTTP         *http.Client

	// says is what the next call for the changes tells of the member.
	round, term int64
	free        int
	tags        []string
	// images are nil until the policy of the cluster was read.
	images []string
	// check is the last look at the place, or nil.
	check any
	// named is the round that the last answer named. Only an alarm is made of it.
	named int64
	// failed says that the last call for the changes had no answer.
	failed bool
}

// Fault is an error that the installation answered.
type Fault struct {
	Code    string
	Details map[string]any
}

func (f Fault) Error() string { return "controller: the installation answered " + f.Code }

// code gives that of a Fault, or empty.
func code(err error) string {
	var f Fault
	_ = errors.As(err, &f)
	return f.Code
}

func (i *Installation) call(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	res, err := i.send(ctx, method, path, http.Header{"Content-Type": {"application/json"}}, body)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(res.Body, mostAnswer))
	if err != nil {
		return errBroke
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(b, out)
}

var errBroke = errors.New("controller: the answer of the installation broke off")

// send gives an answer that is a success. The caller closes its body.
func (i *Installation) send(ctx context.Context, method, path string, head http.Header, body io.Reader) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, method, i.Address+"/gleipnir/member/v1/"+path, body)
	if err != nil {
		return nil, err
	}
	r.Header = head
	r.Header.Set("Gleipnir-Member-Key", i.Key)
	res, err := i.HTTP.Do(r)
	if err != nil {
		return nil, errors.New("controller: the installation does not answer")
	}
	if res.StatusCode < 300 {
		return res, nil
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(res.Body, mostAnswer))
	if err != nil {
		return nil, errBroke
	}
	var e struct {
		Error Fault `json:"error"`
	}
	if json.Unmarshal(b, &e) != nil || e.Error.Code == "" {
		return nil, fmt.Errorf("controller: the installation answered with the status %d", res.StatusCode)
	}
	return nil, e.Error
}

// Changes fetches the signed changes behind a version. Nothing in the answer is believed but the signatures.
func (i *Installation) Changes(ctx context.Context, after int64) ([]members.Signed, int64, error) {
	var out struct {
		Version int64            `json:"version"`
		Round   int64            `json:"round"`
		Changes []members.Signed `json:"changes"`
	}
	says := map[string]any{"protocol": members.Protocol, "members": after, "round": i.round, "term": i.term, "free": i.free,
		"tags": append([]string{}, i.tags...)}
	if i.images != nil {
		says["images"] = i.images
	}
	if i.check != nil {
		says["check"] = i.check
	}
	err := i.call(ctx, "POST", "call", says, &out)
	i.named, i.failed = out.Round, err != nil
	return out.Changes, out.Version, err
}

// leader are the words of every call that only a leader makes.
type leader struct {
	Protocol int64  `json:"protocol"`
	Round    int64  `json:"round"`
	Term     int64  `json:"term"`
	Seen     string `json:"seen"`
}

type placed struct {
	Run    string `json:"run"`
	Member string `json:"member"`
	Number string `json:"number"`
}

type taken struct {
	Seen string `json:"seen"`
	Runs []struct {
		ID      string   `json:"id"`
		Owner   string   `json:"owner"`
		Level   string   `json:"level"`
		Members []string `json:"members"`
	} `json:"runs"`
	Placements []placed `json:"placements"`
}

func (i *Installation) take(ctx context.Context, l leader, want int) (out taken, err error) {
	return out, i.call(ctx, "POST", "take", struct {
		leader
		Want int `json:"want"`
	}{l, want}, &out)
}

// open gives what was taken in and is not placed, and the placements of the round that are not over.
func (i *Installation) open(ctx context.Context, l leader) (out taken, err error) {
	return out, i.call(ctx, "POST", "take", struct {
		leader
		Open bool `json:"open"`
	}{l, true}, &out)
}

func (i *Installation) placed(ctx context.Context, l leader, p placed, state domain.PlacementState, contact *time.Time) error {
	return i.call(ctx, "POST", "placed", struct {
		leader
		placed
		State domain.PlacementState `json:"state"`
		// Contact is for a run that is lost: the last moment at which its member can have heard from a leader.
		Contact *time.Time `json:"last_contact,omitempty"`
	}{l, p, state, contact}, nil)
}

func (i *Installation) wentBack(ctx context.Context, l leader) error {
	return i.call(ctx, "POST", "went_back", l, nil)
}

// held is what the log has, for an installation whose database was put back.
type held struct {
	leader
	Restore    string    `json:"restore"`
	Since      time.Time `json:"log_whole_since"`
	Runs       []string  `json:"runs"`
	Placements []placed  `json:"placements"`
	Ended      []string  `json:"ended"`
}

func (i *Installation) restored(ctx context.Context, h held) (unknown []string, seen string, err error) {
	var out struct {
		Unknown []string `json:"unknown"`
		Seen    string   `json:"seen"`
	}
	err = i.call(ctx, "POST", "restored", h, &out)
	return out.Unknown, out.Seen, err
}

type needs struct {
	Level   string        `json:"level"`
	Image   string        `json:"image"`
	Command []string      `json:"command"`
	Limits  domain.Limits `json:"limits"`
	Inputs  domain.Inputs `json:"inputs"`
	Outputs []string      `json:"outputs"`
	// Workspace are the pieces of the folder, in their order.
	Workspace []struct {
		Bytes int64 `json:"bytes"`
	} `json:"workspace"`
	// Installation is there for a run whose program may call the installation.
	Installation string `json:"installation"`
	// Keys are those that the gateway of the run puts into calls.
	Keys []domain.Key `json:"keys"`
}

func at(run, number, what string) string { return "runs/" + run + "/" + number + "/" + what }

func (i *Installation) needs(ctx context.Context, run, number string) (out needs, err error) {
	return out, i.call(ctx, "GET", at(run, number, "needs"), nil, &out)
}

// credential gives the token with which the program of a run calls the installation. It is never written down.
func (i *Installation) credential(ctx context.Context, run, number string) (token string, err error) {
	var out struct {
		Token string `json:"token"`
	}
	err = i.call(ctx, "POST", at(run, number, "credential"), nil, &out)
	if err == nil && out.Token == "" {
		err = errBroke
	}
	return out.Token, err
}

// keys gives the values of the keys of a run. They are never written down.
func (i *Installation) keys(ctx context.Context, run, number string) (map[string]string, error) {
	var out struct {
		Values map[string]string `json:"values"`
	}
	err := i.call(ctx, "POST", at(run, number, "keys"), nil, &out)
	return out.Values, err
}

// folderPiece writes one piece of the folder to w.
func (i *Installation) folderPiece(ctx context.Context, run, number string, position, size int64, w io.Writer) error {
	res, err := i.send(ctx, "GET", at(run, number, "workspace/"+strconv.FormatInt(position, 10)), http.Header{}, nil)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	n, err := io.Copy(w, io.LimitReader(res.Body, size+1))
	if err == nil && n != size {
		err = errBroke
	}
	return err
}

// resultPiece brings one piece of a part of the result, and resultWhole says that all are there.
func (i *Installation) resultPiece(ctx context.Context, run, number string, part int, position int64, b []byte) error {
	sum := sha256.Sum256(b)
	res, err := i.send(ctx, "PUT", at(run, number, fmt.Sprintf("result/%d/%d", part, position)),
		http.Header{"Content-Type": {"application/octet-stream"}, "Gleipnir-Piece-Sha256": {hex.EncodeToString(sum[:])}}, bytes.NewReader(b))
	if err != nil {
		return err
	}
	return res.Body.Close()
}

func (i *Installation) resultWhole(ctx context.Context, run, number string, part int, size int64, sha384 string) error {
	return i.call(ctx, "POST", at(run, number, "result/"+strconv.Itoa(part)), map[string]any{"bytes": size, "sha384": sha384}, nil)
}

// mostRuns is how many runs one call for events has at most.
const mostRuns = 1000

// toldRun is output of a run behind After events, which stand for Stdout and Stderr bytes. Without events it asks what is kept.
type toldRun struct {
	Run    string      `json:"run"`
	Number string      `json:"number"`
	After  int64       `json:"after"`
	Stdout int64       `json:"stdout"`
	Stderr int64       `json:"stderr"`
	Events []toldEvent `json:"events,omitempty"`
}

type toldEvent struct {
	At     int64  `json:"at"`
	Type   string `json:"type"`
	Stream string `json:"stream"`
	Data   []byte `json:"data,omitempty"`
	Bytes  int64  `json:"bytes,omitempty"`
	Block  bool   `json:"block,omitempty"`
}

type keptRun struct {
	Run    string `json:"run"`
	Number string `json:"number"`
	Kept   int64  `json:"kept"`
	Stdout int64  `json:"stdout"`
	Stderr int64  `json:"stderr"`
	Over   bool   `json:"over"`
}

// events brings output of runs, and gives what is kept of each, in the same order.
func (i *Installation) events(ctx context.Context, runs []toldRun) ([]keptRun, error) {
	var out struct {
		Runs []keptRun `json:"runs"`
	}
	if err := i.call(ctx, "POST", "events", map[string]any{"runs": runs}, &out); err != nil {
		return nil, err
	}
	if len(out.Runs) != len(runs) {
		return nil, errBroke
	}
	for n, r := range out.Runs {
		if t := runs[n]; r.Run != t.Run || r.Number != t.Number || !r.Over && len(t.Events) > 0 && r.Kept != t.After+int64(len(t.Events)) {
			return nil, errBroke
		}
	}
	return out.Runs, nil
}

// toldCalls are the calls of a run in the records of its log behind After and up to Read. Without both it asks what was read.
type toldCalls struct {
	After int64          `json:"after"`
	Read  int64          `json:"read"`
	Calls []domain.Calls `json:"calls,omitempty"`
	// Seal is there when the log is at its end.
	Seal string `json:"seal,omitempty"`
}

type readCalls struct {
	Read int64 `json:"read"`
	Over bool  `json:"over"`
}

// calls tells of the calls of a run, and gives the record up to which they are known.
func (i *Installation) calls(ctx context.Context, run, number string, t toldCalls) (out readCalls, err error) {
	return out, i.call(ctx, "POST", at(run, number, "calls"), t, &out)
}

func (i *Installation) started(ctx context.Context, run, number string) error {
	return i.call(ctx, "POST", at(run, number, "started"), nil, nil)
}

// state tells that of a run, and gives the cause for which it is to stop.
func (i *Installation) state(ctx context.Context, run, number string, s domain.State, e *End) (stop string, err error) {
	in := map[string]any{"state": s}
	if e != nil {
		in["cause"] = e.Cause
		if e.ExitStatus != nil {
			in["exit_status"] = *e.ExitStatus
		}
	}
	var out struct {
		Stop string `json:"stop"`
	}
	err = i.call(ctx, "POST", at(run, number, "state"), in, &out)
	return out.Stop, err
}
