package cred

import (
	"context"
	"errors"
	"time"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/logx"
)

const (
	// sealKey is the key of the key service for the credentials.
	sealKey = "odin-gleipnir-credentials"
	// renewIn is how long before its end the credential of a run that still waits is renewed.
	renewIn = 20 * time.Minute
	// atOnce is how many runs one look takes.
	atOnce = 100
)

// KeyService seals and opens. *sealer.Sealer is one.
type KeyService interface {
	Seal(ctx context.Context, key string, plaintext []byte, aad string) (string, error)
	Open(ctx context.Context, key string, sealed string, aad string) ([]byte, error)
}

// Table keeps the sealed credentials. *store.Store is one.
type Table interface {
	// Credential gives that of a run, and an empty one if it has none.
	Credential(ctx context.Context, run string) (domain.SealedCredential, error)
	// SetCredential replaces that of a run that has one if the new one ends later.
	SetCredential(ctx context.Context, run string, c domain.SealedCredential) error
	// Ending lists runs that have not begun and whose credential ends before a time.
	Ending(ctx context.Context, before time.Time, limit int) ([]string, error)
	// Over lists runs that have ended and still have a credential.
	Over(ctx context.Context, limit int) ([]string, error)
	// DropCredential forgets that of a run.
	DropCredential(ctx context.Context, run string) error
}

// Keeper has the credentials of all runs of an installation.
type Keeper struct {
	Heimdall Heimdall
	Keys     KeyService
	Table    Table
	Tenant   string
}

// place is what a credential belongs to. It opens for nothing else.
func (k *Keeper) place(run string) string {
	return "gleipnir_runs/" + k.Tenant + "/" + run + "/credential"
}

func (k *Keeper) seal(ctx context.Context, run string, c Credential) (domain.SealedCredential, error) {
	sealed, err := k.Keys.Seal(ctx, sealKey, []byte(c.Token), k.place(run))
	return domain.SealedCredential{Sealed: sealed, Ends: c.Ends.UnixMilli()}, err
}

// Begin makes the credential of a run that is about to be written, from the token of its user.
func (k *Keeper) Begin(ctx context.Context, run, token string, scopes []string) (domain.SealedCredential, error) {
	c, err := k.Heimdall.For(ctx, run, token, scopes)
	if err != nil {
		return domain.SealedCredential{}, err
	}
	sealed, err := k.seal(ctx, run, c)
	if err != nil {
		k.End(context.WithoutCancel(ctx), run)
	}
	return sealed, err
}

// End ends the credential of a run that was not written. One that cannot be ended now ends by itself within the hour.
func (k *Keeper) End(ctx context.Context, run string) {
	if err := k.Heimdall.End(ctx, run); err != nil {
		logx.Event(ctx, "run.credential_not_ended", logx.ID(run), logx.ErrorKind("heimdall"))
	}
}

// Hand renews the credential of a run and gives it, for the cluster that is about to begin the run.
func (k *Keeper) Hand(ctx context.Context, run string) (Credential, error) {
	has, err := k.Table.Credential(ctx, run)
	if err != nil {
		return Credential{}, err
	}
	if has.Sealed == "" || has.Ends <= time.Now().UnixMilli() {
		return Credential{}, &Refused{"ended"}
	}
	token, err := k.Keys.Open(ctx, sealKey, has.Sealed, k.place(run))
	if err != nil {
		return Credential{}, err
	}
	defer clear(token)
	c, err := k.Heimdall.For(ctx, run, string(token), has.Scopes)
	if err != nil {
		return Credential{}, err
	}
	sealed, err := k.seal(ctx, run, c)
	if err != nil {
		return Credential{}, err
	}
	return c, k.Table.SetCredential(ctx, run, sealed)
}

// Run renews the credentials of the runs that wait, and ends those of the runs that are over, until ctx ends. Several copies may do it.
func (k *Keeper) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := k.Look(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "run.credentials_not_kept", logx.ErrorKind("look"))
		}
		select {
		case <-t.C:
		case <-ctx.Done():
			return
		}
	}
}

// Look is one round of Run.
func (k *Keeper) Look(ctx context.Context) error {
	ending, err := k.Table.Ending(ctx, time.Now().Add(renewIn), atOnce)
	if err != nil {
		return err
	}
	var faults []error
	for _, run := range ending {
		_, err := k.Hand(ctx, run)
		var refused *Refused
		if errors.As(err, &refused) {
			// The run is told when a cluster asks for its credential.
			logx.Event(ctx, "run.credential_not_renewed", logx.ID(run), logx.ErrorKind("refused"))
			err = nil
		}
		faults = append(faults, err)
	}
	over, err := k.Table.Over(ctx, atOnce)
	faults = append(faults, err)
	for _, run := range over {
		err := k.Heimdall.End(ctx, run)
		var refused *Refused
		if err == nil || errors.As(err, &refused) {
			err = k.Table.DropCredential(ctx, run)
		}
		faults = append(faults, err)
	}
	return errors.Join(faults...)
}
