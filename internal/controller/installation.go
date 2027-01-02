package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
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
	r, err := http.NewRequestWithContext(ctx, method, i.Address+"/gleipnir/member/v1/"+path, body)
	if err != nil {
		return err
	}
	r.Header.Set("Gleipnir-Member-Key", i.Key)
	r.Header.Set("Content-Type", "application/json")
	res, err := i.HTTP.Do(r)
	if err != nil {
		return errors.New("controller: the installation does not answer")
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(res.Body, mostAnswer))
	if err != nil {
		return errors.New("controller: the answer of the installation broke off")
	}
	if res.StatusCode >= 300 {
		var e struct {
			Error Fault `json:"error"`
		}
		if json.Unmarshal(b, &e) != nil || e.Error.Code == "" {
			return fmt.Errorf("controller: the installation answered with the status %d", res.StatusCode)
		}
		return e.Error
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(b, out)
}

// Changes fetches the signed changes behind a version. Nothing in the answer is believed but the signatures.
func (i *Installation) Changes(ctx context.Context, after int64) ([]members.Signed, int64, error) {
	var out struct {
		Version int64            `json:"version"`
		Round   int64            `json:"round"`
		Changes []members.Signed `json:"changes"`
	}
	err := i.call(ctx, "POST", "call", map[string]any{"protocol": members.Protocol, "members": after, "round": i.round, "term": i.term, "free": i.free,
		"tags": append([]string{}, i.tags...)}, &out)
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

func (i *Installation) placed(ctx context.Context, l leader, p placed, state domain.PlacementState) error {
	return i.call(ctx, "POST", "placed", struct {
		leader
		placed
		State domain.PlacementState `json:"state"`
	}{l, p, state}, nil)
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
}

func at(run, number, what string) string { return "runs/" + run + "/" + number + "/" + what }

func (i *Installation) needs(ctx context.Context, run, number string) (out needs, err error) {
	return out, i.call(ctx, "GET", at(run, number, "needs"), nil, &out)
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
