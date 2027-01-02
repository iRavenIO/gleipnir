// Package app starts every service of Gleipnir.
package app

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	root "github.com/iRavenIO/gleipnir"
	"github.com/iRavenIO/gleipnir/internal/api"
	"github.com/iRavenIO/gleipnir/internal/cred"
	"github.com/iRavenIO/gleipnir/internal/follow"
	"github.com/iRavenIO/gleipnir/internal/ledger"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/place"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/gleipnir/internal/tell"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/odin/pkg/version"
	"github.com/iRavenIO/vor/send"
	tellvor "github.com/iRavenIO/vor/tell"
)

const (
	product = "gleipnir"
	// Migrate is the command that brings the tables up to date.
	Migrate = "migrate"

	serviceAPI    = "api"
	serviceFollow = "follow"

	checkEvery = 5 * time.Second
	drainFor   = 5 * time.Second
	finishIn   = 25 * time.Second

	membersEvery = 30 * time.Second

	credentialsEvery = 30 * time.Second

	lookEvery  = 500 * time.Millisecond
	tellEvery  = time.Second
	lostAfter  = 30 * time.Second
	runsAtOnce = 8
	patience   = 5 * time.Minute
	inputsIn   = time.Hour
	outputIn   = 10 * time.Minute
	resultIn   = 10 * time.Minute
)

// Services are the run modes of the program.
var Services = []string{serviceAPI, serviceFollow}

// ErrRefused says that the installed release does not let this one start.
var ErrRefused = errors.New("the installed release refuses this one")

// The tenant names what the installation owns in the shared stores.
var tenantForm = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// boot holds the boot settings: what the program needs before it can read any other.
type boot struct {
	name                             instance.Name
	baseURL, tenant, dbURL, cacheURL string
	queueURL                         string
	keyURL, keyRole, keyTokenFile    string
	placeKind                        string
	trust                            *members.Trust
	vorURL, vorDir, vorTokenFile     string
	httpAddr, internalAddr           string
	proxies                          int
	debug                            bool
}

func readBoot(get func(string) string, command string) (boot, error) {
	b := boot{keyTokenFile: get("ODIN_KEYSERVICE_TOKEN_FILE"), httpAddr: ":8080", internalAddr: ":8081", proxies: 1, debug: get("ODIN_LOG_LEVEL") == "debug",
		vorURL: get("ODIN_VOR_URL"), vorDir: cmp.Or(get("ODIN_VOR_DIR"), "/var/lib/odin/vor"),
		vorTokenFile: cmp.Or(get("ODIN_VOR_TOKEN_FILE"), "/var/run/odin/vor.token")}
	var name string
	needed := map[string]*string{
		"ODIN_NAME": &name, "ODIN_BASE_URL": &b.baseURL, "ODIN_TENANT_ID": &b.tenant,
		"ODIN_GLEIPNIR_DB_URL": &b.dbURL, "ODIN_CACHE_URL": &b.cacheURL,
	}
	if command != Migrate {
		needed["ODIN_QUEUE_URL"], needed["ODIN_KEYSERVICE_URL"] = &b.queueURL, &b.keyURL
		if b.keyTokenFile == "" {
			needed["ODIN_KEYSERVICE_ROLE"] = &b.keyRole
		}
	}
	if command == serviceFollow {
		needed["GLEIPNIR_PLACE"] = &b.placeKind
	}
	var missing []string
	for setting, to := range needed {
		if *to = get(setting); *to == "" {
			missing = append(missing, setting)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return b, fmt.Errorf("missing boot settings: %s", strings.Join(missing, ", "))
	}
	var err error
	if b.name, err = instance.Parse(name); err != nil {
		return b, err
	}
	if !tenantForm.MatchString(b.tenant) {
		return b, errors.New("ODIN_TENANT_ID is not an id")
	}
	if v := get("ODIN_HTTP_ADDR"); v != "" {
		b.httpAddr = v
	}
	if v := get("ODIN_INTERNAL_ADDR"); v != "" {
		b.internalAddr = v
	}
	if v := get("ODIN_TRUSTED_PROXIES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return b, errors.New("ODIN_TRUSTED_PROXIES is not a count")
		}
		b.proxies = n
	}
	if v := get("GLEIPNIR_TRUST_FILE"); v != "" && command != Migrate {
		if b.trust, err = members.ReadTrust(v); err != nil {
			return b, fmt.Errorf("GLEIPNIR_TRUST_FILE: %w", err)
		}
		if b.trust.Installation != b.tenant {
			return b, errors.New("GLEIPNIR_TRUST_FILE is that of another installation")
		}
	}
	return b, nil
}

type program struct {
	boot
	service  string
	db       *rq.DB
	cache    cache.Client
	queue    *queue.Conn
	settings *settings.Set
	keys     *sealer.Sealer
	files    *objects
	install  *install.Reader
	place    place.Place
	teller   *tellvor.Teller
}

// open makes the connections. The caller closes the program also when open fails.
func (p *program) open() (err error) {
	if p.db, err = rq.Open(p.dbURL); err != nil {
		return err
	}
	if p.cache, err = cache.Open(p.cacheURL, p.name); err != nil {
		return err
	}
	p.install = install.NewReader(p.cache, clock.System{})
	if p.service == Migrate {
		return nil
	}
	// The user in the address chooses the installation's account.
	if p.queue, err = queue.Open(p.queueURL, p.tenant); err != nil {
		return err
	}
	var keys *sealer.Sealer
	if p.keyTokenFile != "" {
		keys, err = sealer.OpenWithTokenFile(p.keyURL, p.keyTokenFile, p.name)
	} else {
		keys, err = sealer.Open(p.keyURL, p.keyRole, p.name)
	}
	if err != nil {
		return err
	}
	p.settings, p.keys = root.Settings().OpenWith(keys), keys
	p.files = &objects{settings: p.settings, tenant: p.tenant}
	if p.service == serviceAPI {
		p.teller, err = tellvor.New(tellvor.Options{Service: product, Dir: p.vorDir, Address: cmp.Or(p.vorURL, p.baseURL), Audience: p.baseURL,
			Credential: send.TokenFile(p.vorTokenFile), Install: p.install, Most: p.mostWaiting})
	}
	return err
}

func (p *program) mostWaiting() int64 { return p.settings.Int("gleipnir.ledger.waiting") }

// ledger is without a Teller in every service but the API.
func (p *program) ledger() ledger.Ledger {
	if p.teller == nil {
		return ledger.Ledger{}
	}
	return ledger.Ledger{Teller: ledger.Vor{Teller: p.teller, Install: p.install, Most: p.mostWaiting}, Installation: p.tenant}
}

func (p *program) close() {
	if p.teller != nil {
		_ = p.teller.Close()
	}
	if p.queue != nil {
		p.queue.Close()
	}
	if p.cache != nil {
		_ = p.cache.Close()
	}
}

// Run does what the first argument of the program names: a service until ctx ends, or `migrate`.
func Run(ctx context.Context, command string) error {
	b, err := readBoot(os.Getenv, command)
	if err != nil {
		return err
	}
	logx.Setup(os.Stdout, logx.Word(command), b.debug)
	p := &program{boot: b, service: command}
	if command == serviceFollow {
		if p.place, err = openPlace(b.placeKind); err != nil {
			return err
		}
	}
	defer p.close()
	if err := p.open(); err != nil {
		return err
	}
	state, err := p.install.State(ctx)
	if err != nil {
		return err
	}
	if err := version.CheckStart(state.Version, state.UpgradingTo); err != nil {
		return fmt.Errorf("%w: %w", ErrRefused, err)
	}
	if command == Migrate {
		applied, err := migrate.RQLite(ctx, p.db, product, root.Migrations)
		if err != nil {
			return err
		}
		logx.Event(ctx, "migrate.rqlite", logx.Count(len(applied)))
		return nil
	}
	if command == NewListKey {
		print, err := p.newListKey(ctx)
		if err != nil {
			return err
		}
		_, err = fmt.Println(print)
		return err
	}
	return p.serve(ctx)
}

func (p *program) ready(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, checkEvery)
	defer cancel()
	if !p.settings.Ready() || p.cache.Ping(ctx) != nil {
		return false
	}
	behind, err := migrate.Behind(ctx, p.db, product, root.Migrations)
	return err == nil && !behind
}

func (p *program) store() *store.Store {
	return &store.Store{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
}

// credentials keeps those of the runs that reach the installation.
func (p *program) credentials() *cred.Keeper {
	return &cred.Keeper{Keys: p.keys, Table: p.store(), Tenant: p.tenant, Heimdall: cred.Heimdall{Base: p.baseURL,
		Key: func(ctx context.Context) ([]byte, error) {
			key, err := p.settings.Secret(ctx, root.KeySetting)
			if errors.Is(err, settings.ErrNotSet) {
				return nil, nil
			}
			return key, err
		}}}
}

// reached is the address of the installation for a program in a cluster.
func (p *program) reached() string {
	if a := p.settings.Text(root.AddressSetting); a != "" {
		return strings.TrimRight(a, "/")
	}
	return strings.TrimRight(p.baseURL, "/")
}

// directory is nil without the keys of the administrators.
func (p *program) directory() *members.Directory {
	if p.trust == nil {
		return nil
	}
	return &members.Directory{Trust: *p.trust, From: p.store()}
}

// router registers the routes of the service. `follow` has none.
func (p *program) router() *authz.Router {
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: product, Cache: p.cache, Clock: clock.System{}, Proxies: p.proxies},
		BaseURL:      p.baseURL,
		InstallState: p.install.Phase,
		Verifier:     credential.NewVerifier(credential.Config{BaseURL: p.baseURL, Tenant: p.tenant}, p.cache, clock.System{}),
	})
	if p.service == serviceAPI {
		(&api.Handlers{Store: p.store(), Files: p.files, Members: p.directory(), Settings: p.settings, Ledger: p.ledger(),
			Credentials: p.credentials(), Address: p.reached}).Routes(rt)
	}
	return rt
}

func (p *program) member(id string) *follow.Member {
	return &follow.Member{Copy: id, Store: p.store(), Place: p.place, Files: p.files,
		Row:    store.Place{Kind: p.placeKind, Name: p.placeKind},
		AtOnce: runsAtOnce, Every: lookEvery, Lost: lostAfter, Patience: patience, InputsIn: inputsIn, OutputIn: outputIn, ResultIn: resultIn}
}

// until waits for ready and tells whether it came before ctx ended.
func until(ctx context.Context, every time.Duration, ready func() bool) bool {
	t := time.NewTicker(every)
	defer t.Stop()
	for !ready() {
		select {
		case <-t.C:
		case <-ctx.Done():
			return false
		}
	}
	return ctx.Err() == nil
}

// health adds the two health routes to the internal port.
func health(next http.Handler, ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

// serve answers on both ports until ctx ends, then drains.
func (p *program) serve(ctx context.Context) error {
	// Background work outlives ctx: it is stopped only after the running requests have ended.
	background, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	following, stopFollowing := context.WithCancel(ctx)
	var work sync.WaitGroup
	defer func() {
		stopFollowing()
		stopBackground()
		work.Wait()
	}()
	// Also declares the settings to Odin.
	if err := p.settings.Start(background, p.cache, p.queue); err != nil {
		return err
	}
	id := ids.New("cpy")
	var ready, stopping atomic.Bool
	up := func() bool { return ready.Load() && !stopping.Load() }
	// An upgrade counts this copy only while it is ready.
	work.Go(func() { version.Report(background, p.cache, product, p.service, id, up) })

	check := func() {
		now := p.ready(ctx)
		if !ready.Swap(now) && now {
			logx.Event(ctx, "service.ready")
		}
	}
	rt := p.router()
	metrics := &httpx.Metrics{}
	internal := http.NewServeMux()
	internal.Handle("/", metrics.Count(rt.Internal()))
	internal.Handle("GET /metrics", metrics)
	failed := make(chan error, 2)
	var servers []*http.Server
	defer func() {
		for _, s := range servers {
			_ = s.Close()
		}
	}()
	listen := func(address string, h http.Handler) error {
		l, err := net.Listen("tcp", address)
		if err != nil {
			return err
		}
		s := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, s)
		work.Go(func() {
			if err := s.Serve(l); !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		})
		return nil
	}
	if err := listen(p.httpAddr, metrics.Count(rt.Public())); err != nil {
		return err
	}
	if err := listen(p.internalAddr, health(internal, up)); err != nil {
		return err
	}
	if p.service == serviceAPI {
		// The runs of all clusters are written down by this service, so it tells of them.
		work.Go(func() {
			(&tell.Publisher{Store: p.store(), Queue: p.queue, Every: tellEvery, After: checkEvery}).Run(background)
		})
		work.Go(func() { p.teller.Run(background) })
		work.Go(func() {
			if until(background, lookEvery, p.settings.Ready) {
				(&ledger.Recorder{Store: p.store(), Ledger: p.ledger(), Cache: p.cache, Copy: id, Every: tellEvery, After: checkEvery}).Run(background)
			}
		})
		work.Go(func() {
			if until(background, lookEvery, p.settings.Ready) {
				p.credentials().Run(background, credentialsEvery)
			}
		})
	}
	if p.service == serviceFollow {
		// It answers nobody, so it stops at once when it is told to.
		work.Go(func() {
			if until(following, lookEvery, ready.Load) {
				p.notarize(following)
			}
		})
		work.Go(func() {
			// Before the settings are read there is no object store, and a run that needs it would fail.
			if until(following, lookEvery, p.settings.Ready) {
				if d := p.directory(); d != nil {
					work.Go(func() { store.Watch(following, p.store(), d, membersEvery) })
				}
				p.member(id).Run(following)
			}
		})
	}

	tick := time.NewTicker(checkEvery)
	defer tick.Stop()
	for check(); ctx.Err() == nil; {
		select {
		case <-tick.C:
			check()
		case err := <-failed:
			return err
		case <-ctx.Done():
		}
	}

	stopping.Store(true)
	<-time.After(drainFor) // the entry stops sending requests here once /readyz fails
	end, cancel := context.WithTimeout(background, finishIn)
	defer cancel()
	ended := make([]error, len(servers))
	var closing sync.WaitGroup
	for i, s := range servers {
		closing.Go(func() { ended[i] = s.Shutdown(end) })
	}
	closing.Wait()
	return errors.Join(ended...)
}
