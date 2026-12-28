package members

import (
	"context"
	"errors"
	"sync"
)

// ErrWentBack says that the stored changes end before a version that was seen, or are others than the checkpoint names.
var ErrWentBack = errors.New("members: the stored changes went back")

// Changes reads the signed changes behind a version, in order, and the version of the newest.
type Changes interface {
	Changes(ctx context.Context, after int64) (changes []Signed, newest int64, err error)
}

// Directory is the list as this program checked it. It checks each change once, and
// takes no list that is shorter than the one it had. After a restart it knows only the checkpoint of the trust.
type Directory struct {
	Trust Trust
	From  Changes

	mu   sync.Mutex
	list *List
}

// List gives the newest list.
func (d *Directory) List(ctx context.Context) (List, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.list == nil {
		l := d.Trust.Start()
		d.list = &l
	}
	changes, newest, err := d.From.Changes(ctx, d.list.Version)
	if err != nil {
		return List{}, err
	}
	if newest < d.list.Version {
		return List{}, ErrWentBack
	}
	for _, s := range changes {
		next, err := d.list.Next(s)
		if err != nil {
			return List{}, err
		}
		d.list = &next
	}
	if d.list.short() {
		return List{}, ErrWentBack
	}
	return *d.list, nil
}
