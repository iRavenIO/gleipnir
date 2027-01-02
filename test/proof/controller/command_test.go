//go:build proof

package controller

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/api"
	"github.com/iRavenIO/gleipnir/internal/controller"
	"github.com/iRavenIO/gleipnir/internal/cred"
	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/gleipnir/internal/filestest"
	"github.com/iRavenIO/gleipnir/internal/kube"
	"github.com/iRavenIO/gleipnir/internal/members"
	"github.com/iRavenIO/gleipnir/internal/placement"
	"github.com/iRavenIO/gleipnir/internal/raftstore"
	"github.com/iRavenIO/gleipnir/internal/rqtest"
	"github.com/iRavenIO/gleipnir/internal/store"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
)

const (
	home       = "gleipnir"
	deployment = "deployment/gleipnir-controller"
	account    = "gleipnir-controller"
)

// installation is the API of this repository on the machine of the test, with a stand-in for its database.
type installation struct {
	t      *testing.T
	url    string
	web    *http.Client
	store  *store.Store
	issuer *testkit.Issuer
	// caller is the credential that the calls have, or empty for that of the person.
	caller string
	person string
	key    ed25519.PrivateKey
	list   members.List
	// away cuts every call of a member.
	away atomic.Bool
}

type usual struct{}

func (usual) Text(string) string           { return domain.LevelNormal }
func (usual) Map(string) map[string]string { return nil }

// open starts the API on an address that the pods reach, and gives its certificate.
func open(t *testing.T, address string) (*installation, string) {
	t.Helper()
	authz.RegisterRole("admin", api.MayCreate, api.MayGiveKeys, api.MayRead, api.MayControl, api.MayManage)
	clk := testkit.Clock(time.Now())
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	go func() {
		for ctx.Err() == nil {
			time.Sleep(50 * time.Millisecond)
			clk.Add(time.Since(clk.Now()))
		}
	}()
	db, _ := rqtest.Open(t)
	c := testkit.Cache(clk)
	i := &installation{t: t, issuer: testkit.NewIssuer(t, c, clk), person: ids.New("usr")}
	i.store = &store.Store{DB: db, Tenant: i.issuer.Tenant, Clock: clk}
	public, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	i.key = key
	trust := members.Trust{Installation: "tnt_a", ListKey: strings.Repeat("l", 43), Administrators: []string{base64.StdEncoding.EncodeToString(public)}}
	i.list = trust.Start()
	h := &api.Handlers{Store: i.store, Files: &filestest.Store{}, Settings: usual{}, Members: &members.Directory{Trust: trust, From: i.store}}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "gleipnir", Cache: c, Clock: clk}, BaseURL: i.issuer.Base,
		InstallState: func(context.Context) (string, error) { return install.Installed, nil }, Verifier: i.issuer.Verifier()})
	i.heimdall(h)
	h.Routes(rt)

	own, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	about := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "proof"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, IPAddresses: []net.IP{net.ParseIP(address)}}
	der, err := x509.CreateCertificate(rand.Reader, about, about, own.Public(), own)
	require.NoError(t, err)
	web := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if i.away.Load() && strings.HasPrefix(r.URL.Path, "/gleipnir/member/") {
			panic(http.ErrAbortHandler)
		}
		rt.Public().ServeHTTP(w, r)
	}))
	_ = web.Listener.Close()
	web.Listener, err = net.Listen("tcp", net.JoinHostPort(address, "0"))
	require.NoError(t, err)
	web.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: own}}, MinVersion: tls.VersionTLS12}
	web.StartTLS()
	t.Cleanup(web.Close)
	i.url = web.URL
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certificate)
	i.web = &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}
	return i, string(certificate)
}

func (i *installation) call(method, path string, in any) (int, map[string]any) {
	i.t.Helper()
	b, err := json.Marshal(in)
	require.NoError(i.t, err)
	if in == nil {
		b = nil
	}
	status, b := i.raw(method, path, b)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return status, out
}

func (i *installation) raw(method, path string, b []byte) (int, []byte) {
	i.t.Helper()
	r, err := http.NewRequestWithContext(i.t.Context(), method, i.url+"/gleipnir/v1/"+path, bytes.NewReader(b))
	require.NoError(i.t, err)
	caller := i.caller
	if caller == "" {
		caller = i.issuer.Token(i.t, map[string]any{"role": "admin", "sub": i.person})
	}
	r.Header.Set("Authorization", "Bearer "+caller)
	r.Header.Set("Idempotency-Key", ids.New("key"))
	r.Header.Set("Content-Type", "application/json")
	res, err := i.web.Do(r)
	require.NoError(i.t, err)
	defer func() { _ = res.Body.Close() }()
	b, err = io.ReadAll(res.Body)
	require.NoError(i.t, err)
	return res.StatusCode, b
}

func (i *installation) change(c members.Change) {
	i.t.Helper()
	c.Installation, c.Version = "tnt_a", i.list.Version+1
	c.Round, _ = i.list.RoundAfter(c)
	s, err := members.Sign(c, i.key)
	require.NoError(i.t, err)
	path := "members"
	if len(c.Members) == 1 {
		path += "/" + c.Members[0].ID
	}
	status, out := i.call("PATCH", path, s)
	require.Equal(i.t, 200, status, out)
	i.list, err = i.list.Next(s)
	require.NoError(i.t, err)
}

// heimdall gives the API a stand-in that makes a token that is easy to find.
func (i *installation) heimdall(h *api.Handlers) {
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"token":"%s%d","expires_in":3600}`, markOfTokens, time.Now().UnixNano())
	}))
	i.t.Cleanup(web.Close)
	h.Address = func() string { return "https://odin.example.com" }
	h.Credentials = &cred.Keeper{Keys: unsealed{}, Table: i.store, Tenant: i.store.Tenant,
		Heimdall: cred.Heimdall{Base: web.URL, Key: func(context.Context) ([]byte, error) { return []byte("a key"), nil }}}
}

const markOfTokens = "credential-of-a-run-"

type unsealed struct{}

func (unsealed) Seal(_ context.Context, _ string, b []byte, _ string) (string, error) {
	return string(b), nil
}
func (unsealed) Open(_ context.Context, _, sealed, _ string) ([]byte, error) {
	return []byte(sealed), nil
}

func (i *installation) ask(n int, command ...string) (made []string) {
	i.t.Helper()
	for range n {
		status, out := i.call("POST", "runs", map[string]any{"kind": "command", "image": domain.ImageStandard, "command": command, "limits": map[string]any{"time_seconds": 900}})
		require.Equal(i.t, 201, status, out)
		made = append(made, out["id"].(string))
	}
	return made
}

// withFolder makes a run with a folder and sends the folder.
func (i *installation) withFolder(folder []byte, outputs []string, command ...string) string {
	i.t.Helper()
	sum := sha256.Sum256(folder)
	status, out := i.call("POST", "runs", map[string]any{"kind": "command", "image": domain.ImageStandard, "command": command, "outputs": append([]string{}, outputs...),
		"inputs": map[string]any{"workspace": map[string]any{"bytes": len(folder), "sha256": hex.EncodeToString(sum[:])}}})
	require.Equal(i.t, 201, status, out)
	id := out["id"].(string)
	status, b := i.raw("PUT", "runs/"+id+"/inputs/workspace?position=0", folder)
	require.Equal(i.t, 200, status, string(b))
	return id
}

func (i *installation) fetch(path string) []byte {
	i.t.Helper()
	status, b := i.raw("GET", path, nil)
	require.Equal(i.t, 200, status, path)
	return b
}

// states counts the runs by their state.
// output joins the output of a run, with the sizes of its gaps. A position that is missing or double fails.
func (i *installation) output(run string) (out map[string]string, gaps []int) {
	i.t.Helper()
	out = map[string]string{}
	for after := 0; ; {
		status, page := i.call("GET", fmt.Sprintf("runs/%s/events?limit=100&after=%d", run, after), nil)
		require.Equal(i.t, 200, status, page)
		events := page["events"].([]any)
		if len(events) == 0 {
			return out, gaps
		}
		for _, one := range events {
			e := one.(map[string]any)
			after++
			require.EqualValues(i.t, after, e["position"])
			switch e["type"] {
			case "output":
				b, err := base64.StdEncoding.DecodeString(e["data"].(string))
				require.NoError(i.t, err)
				out[e["stream"].(string)] += string(b)
			case "gap":
				gaps = append(gaps, int(e["bytes"].(float64)))
			}
		}
	}
}

func (i *installation) states(of []string) map[string]int {
	i.t.Helper()
	marks, args := strings.TrimSuffix(strings.Repeat("?,", len(of)), ","), []any{}
	for _, id := range of {
		args = append(args, id)
	}
	rows, err := i.store.DB.Query(i.t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT state FROM gleipnir_runs WHERE id IN (" + marks + ")", Args: args})
	require.NoError(i.t, err)
	out := map[string]int{}
	for rows.Next() {
		var s string
		require.NoError(i.t, rows.Scan(&s))
		out[s]++
	}
	return out
}

func (i *installation) until(what string, within time.Duration, ok func() bool) {
	i.t.Helper()
	for end := time.Now().Add(within); !ok(); time.Sleep(time.Second) {
		if time.Now().After(end) {
			logs, _ := exec.Command("kubectl", "-n", home, "logs", "-l", "app=gleipnir-controller", "--tail", "40", "--prefix").CombinedOutput()
			require.Fail(i.t, what+" did not happen", "%s\n%v", logs, shows(i.t))
		}
	}
}

// kubectl acts as the administrator of the cluster.
func kubectl(t *testing.T, in string, args ...string) string {
	t.Helper()
	c := exec.Command("kubectl", args...)
	c.Stdin = strings.NewReader(in)
	var said, wrong bytes.Buffer
	c.Stdout, c.Stderr = &said, &wrong
	require.NoError(t, c.Run(), "kubectl %s: %s", args, wrong.String())
	return said.String()
}

func shows(t *testing.T) (s controller.MemberState) {
	t.Helper()
	var m controller.Member
	require.NoError(t, json.Unmarshal([]byte(kubectl(t, "", "-n", home, "get", "members.gleipnir.iraven.io", "gleipnir", "-o", "json")), &m))
	return m.Status
}

// kill ends the process of the copy that works, with the signal that nobody can hold up. Then its pod goes, so that the next one does not wait.
func kill(t *testing.T) string {
	t.Helper()
	pod := kubectl(t, "", "-n", home, "get", "lease", "gleipnir-controller", "-o", "jsonpath={.spec.holderIdentity}")
	if pod == "" {
		return ""
	}
	at, err := exec.Command("kubectl", "-n", home, "get", "pod", pod, "-o", "jsonpath={.spec.nodeName} {.status.containerStatuses[0].containerID}").Output()
	node, id, ok := strings.Cut(string(at), " containerd://")
	if err != nil || !ok {
		return ""
	}
	said, err := exec.Command("docker", "exec", node, "sh", "-c",
		`kill -KILL "$(crictl inspect --output go-template --template '{{.info.pid}}' `+id+`)"`).CombinedOutput()
	if err != nil {
		t.Logf("%s: %s", pod, said)
		return ""
	}
	kubectl(t, "", "-n", home, "delete", "pod", pod, "--grace-period=0", "--force", "--wait=false")
	return pod
}

// made watches the runs of the base: under each name, the uids of the objects and the ids that the base gave.
type made struct {
	mu   sync.Mutex
	uids map[string]map[string]bool
	ids  map[string]map[string]bool
}

func watch(t *testing.T) *made {
	t.Helper()
	m := &made{uids: map[string]map[string]bool{}, ids: map[string]map[string]bool{}}
	follow := func() error {
		c := exec.CommandContext(t.Context(), "kubectl", "get", "-A", "runs.aviary.iraven.io", "--watch", "--output-watch-events", "-o", "json")
		out, err := c.StdoutPipe()
		if err != nil {
			return err
		}
		if err := c.Start(); err != nil {
			return err
		}
		defer func() { _ = c.Wait() }()
		return m.read(out)
	}
	go func() {
		// The cluster ends every watch after 30 to 60 minutes. The next one begins with all objects that are there.
		for t.Context().Err() == nil {
			err := follow()
			if t.Context().Err() == nil {
				t.Logf("the watch ended and begins again: %v", err)
				time.Sleep(200 * time.Millisecond)
			}
		}
	}()
	return m
}

func (m *made) read(from io.Reader) error {
	for d := json.NewDecoder(from); ; {
		var e struct {
			Object struct {
				Meta   kube.Meta `json:"metadata"`
				Status struct {
					ID string `json:"id"`
				} `json:"status"`
			} `json:"object"`
		}
		if err := d.Decode(&e); err != nil {
			return err
		}
		m.mu.Lock()
		for into, v := range map[*map[string]map[string]bool]string{&m.uids: e.Object.Meta.UID, &m.ids: e.Object.Status.ID} {
			if v == "" {
				continue
			}
			if (*into)[e.Object.Meta.Name] == nil {
				(*into)[e.Object.Meta.Name] = map[string]bool{}
			}
			(*into)[e.Object.Meta.Name][v] = true
		}
		m.mu.Unlock()
	}
}

func (m *made) once(t *testing.T, runs []string) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range runs {
		require.Len(t, m.uids[controller.NameOf(id)], 1, "the objects of %s", id)
		require.Len(t, m.ids[controller.NameOf(id)], 1, "the starts of %s", id)
	}
}

// down ends both copies.
func (i *installation) down() {
	i.t.Helper()
	kubectl(i.t, "", "-n", home, "scale", deployment, "--replicas=0")
	i.until("the end of both copies", 2*time.Minute, func() bool {
		return kubectl(i.t, "", "-n", home, "get", "pods", "-l", "app=gleipnir-controller", "-o", "name") == ""
	})
}

func TestCommand(t *testing.T) {
	i, certificate := open(t, os.Getenv("HOST_ADDRESS"))
	status, out := i.call("POST", "members/words", nil)
	require.Equal(t, 201, status, out)
	secret, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "installation", "namespace": home},
		"stringData": map[string]any{"word": out["word"], "certificate": certificate}})
	require.NoError(t, err)
	kubectl(t, string(secret), "apply", "-f", "-")
	manifest, err := os.ReadFile("command.yaml")
	require.NoError(t, err)
	kubectl(t, strings.NewReplacer("@IMAGE@", os.Getenv("CONTROLLER_IMAGE"), "@URL@", i.url).Replace(string(manifest)), "apply", "-f", "-")
	seen := watch(t)

	// The join, and the confirmation by an administrator who compares the fingerprint.
	i.until("the join", 3*time.Minute, func() bool { return shows(t).Fingerprint != "" })
	_, out = i.call("GET", "members", nil)
	row := out["members"].([]any)[0].(map[string]any)
	member := members.Entry{ID: row["id"].(string), State: members.Active, PublicKey: row["public_key"].(string),
		CorePin: []string{strings.TrimPrefix(kubectl(t, "", "get", "clusterpolicy", "aviary", "-o", "jsonpath={.status.coreFingerprint}"), "sha384:")}, Vote: true}
	require.Equal(t, shows(t).ID, member.ID)
	i.change(members.Change{Members: []members.Entry{member}})
	i.until("it leads", 2*time.Minute, func() bool { return shows(t).Leads })

	t.Run("a credential for the gateway, and none in the box", func(t *testing.T) {
		// It runs in an image of the policy that is not the standard one, which the installation knows from the controller.
		// The program says what its variable holds, and how many of its files and processes hold a credential. The search has the mark in two
		// parts, so that it does not find itself.
		status, out := i.call("POST", "runs", map[string]any{"kind": "command", "image": "second", "scopes": []string{"huginn.call"},
			"command": []string{"sh", "-c", `m=credential-of; m=$m-a-run; echo "variable: $ODIN_TOKEN"; echo "found: $( (env; cat /proc/[0-9]*/environ; grep -rs "$m" /etc /run /tmp /var /workspace /home /root) 2>/dev/null | grep -c "$m")"`}})
		require.Equal(t, 201, status, out)
		run := out["id"].(string)
		i.until("its end", 6*time.Minute, func() bool {
			is := i.states([]string{run})
			return is[string(domain.Completed)]+is[string(domain.Failed)]+is[string(domain.Interrupted)] == 1
		})
		_, shown := i.call("GET", "runs/"+run, nil)
		require.Equal(t, string(domain.Completed), shown["state"], shown["cause"])
		said, _ := i.output(run)
		require.Regexp(t, `^variable: \S+\nfound: 0\n$`, said["stdout"])
		for _, kind := range []string{"runs.aviary.iraven.io", "assignments.gleipnir.iraven.io", "secrets", "configmaps"} {
			require.NotContains(t, kubectl(t, "", "get", kind, "-A", "-o", "json"), markOfTokens, kind)
		}
	})

	t.Run("a key for one run", i.giveKey)

	t.Run("children end with their parent", i.children)

	t.Run("owners", i.owners)

	t.Run("100 runs and 10 kills", func(t *testing.T) {
		began := time.Now()
		rows := func(of string) (n int) {
			require.NoError(t, i.store.DB.QueryOne(t.Context(), rq.Weak, rq.Stmt{SQL: "SELECT COUNT(*) FROM " + of}, &n))
			return n
		}
		const patches = "gleipnir_results WHERE number = 0"
		placed, patched := rows("gleipnir_placements"), rows(patches)
		runs := i.ask(100, "sh", "-c", "sleep 1; echo done")
		var killed []string
		next := 5
		i.until("the end of 100 runs", 35*time.Minute, func() bool {
			is := i.states(runs)
			over := is[string(domain.Completed)] + is[string(domain.Failed)] + is[string(domain.Interrupted)]
			if len(killed) < 10 && over >= next {
				if pod := kill(t); pod != "" {
					killed, next = append(killed, pod), next+9
					t.Logf("%s: killed %s with %v", time.Since(began).Round(time.Second), pod, is)
				}
			}
			return over == 100
		})
		require.Len(t, killed, 10)
		require.Equal(t, map[string]int{string(domain.Completed): 100}, i.states(runs))
		seen.once(t, runs)
		require.Equal(t, 100, rows("gleipnir_placements")-placed)
		require.Equal(t, 100, rows(patches)-patched, "each run has its patch")
		// A program that ends while no controller is there leaves the size of its output in the log of its run.
		whole := 0
		for _, run := range runs {
			out, gaps := i.output(run)
			if gaps == nil {
				whole++
				require.Equal(t, map[string]string{"stdout": "done\n"}, out)
				continue
			}
			require.Empty(t, out)
			require.Equal(t, []int{5}, gaps)
		}
		t.Logf("100 runs in %s, the output of %d is whole", time.Since(began).Round(time.Second), whole)
	})

	t.Run("100 quick programs", func(t *testing.T) {
		began := time.Now()
		runs := i.ask(100, "sh", "-c", "echo hello; echo problem >&2")
		i.until("their end", 30*time.Minute, func() bool { return i.states(runs)[string(domain.Completed)] == 100 })
		whole := 0
		for _, run := range runs {
			if out, gaps := i.output(run); gaps == nil && maps.Equal(out, map[string]string{"stdout": "hello\n", "stderr": "problem\n"}) {
				whole++
			}
		}
		t.Logf("100 quick programs in %s", time.Since(began).Round(time.Second))
		require.Equal(t, 100, whole)
	})

	t.Run("the installation is away for five minutes, and the controller dies twice", func(t *testing.T) {
		run := i.ask(1, "sh", "-c", "i=0; while [ $i -lt 4000 ]; do echo line $i; i=$((i+1)); sleep 0.1; done")
		i.until("its first lines", 4*time.Minute, func() bool { out, _ := i.output(run[0]); return out["stdout"] != "" })
		i.away.Store(true)
		time.Sleep(5 * time.Minute)
		i.away.Store(false)
		for range 2 {
			require.NotEmpty(t, kill(t))
			time.Sleep(20 * time.Second)
		}
		i.until("its end", 8*time.Minute, func() bool { return i.states(run)[string(domain.Completed)] == 1 })
		var want strings.Builder
		for n := range 4000 {
			fmt.Fprintf(&want, "line %d\n", n)
		}
		out, gaps := i.output(run[0])
		require.Empty(t, gaps)
		require.Equal(t, map[string]string{"stdout": want.String()}, out)
		seen.once(t, run)
	})

	t.Run("an image that cannot be pulled", func(t *testing.T) {
		was := kubectl(t, "", "get", "clusterpolicy", "aviary", "-o", "jsonpath={.spec.images[0].reference}")
		set := func(reference string) {
			patch, err := json.Marshal([]map[string]string{{"op": "replace", "path": "/spec/images/0/reference", "value": reference}})
			require.NoError(t, err)
			kubectl(t, "", "patch", "clusterpolicy", "aviary", "--type=json", "-p", string(patch))
		}
		name, _, _ := strings.Cut(was, "@")
		set(name + "@sha256:" + strings.Repeat("0", 64))
		defer set(was)
		run := i.ask(1, "true")
		i.until("its end", 15*time.Minute, func() bool { return i.states(run)[string(domain.Failed)] == 1 })
		_, out := i.call("GET", "runs/"+run[0], nil)
		t.Log(out["cause"])
		require.Contains(t, out["cause"], "image")
	})

	t.Run("a stop", func(t *testing.T) {
		run := i.ask(1, "sleep", "800")
		i.until("it runs", 4*time.Minute, func() bool { return i.states(run)[string(domain.Running)] == 1 })
		status, out := i.call("POST", "runs/"+run[0]+"/stop", nil)
		require.Less(t, status, 300, out)
		i.until("its end", 3*time.Minute, func() bool { return i.states(run)[string(domain.Interrupted)] == 1 })
	})

	t.Run("a folder in, and the result out", func(t *testing.T) {
		var folder bytes.Buffer
		w := tar.NewWriter(&folder)
		for name, text := range map[string]string{"in.txt": "before\n", "stays.txt": "the same\n"} {
			require.NoError(t, w.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(text)), Typeflag: tar.TypeReg}))
			_, _ = io.WriteString(w, text)
		}
		require.NoError(t, w.Close())
		one := i.withFolder(folder.Bytes(), nil, "sh", "-c", "echo hi > a.txt")
		two := i.withFolder(folder.Bytes(), []string{"out/big", "none"}, "sh", "-c", "cat in.txt && mkdir out && head -c 20000000 /dev/zero > out/big && echo after > in.txt && rm stays.txt")
		i.until("both end well", 8*time.Minute, func() bool { return i.states([]string{one, two})[string(domain.Completed)] == 2 })
		patch := string(i.fetch("runs/" + one + "/result/patch"))
		require.Equal(t, 1, strings.Count(patch, "diff --git"), patch)
		require.Contains(t, patch, "b/a.txt")
		require.Contains(t, patch, "+hi")
		patch = string(i.fetch("runs/" + two + "/result/patch"))
		require.Contains(t, patch, "+after")
		require.Contains(t, patch, "-the same")
		require.Equal(t, make([]byte, 20000000), i.fetch("runs/"+two+"/result/out/big"))
		_, out := i.call("GET", "runs/"+two+"/result", nil)
		require.Len(t, out["outputs"], 1)
	})

	t.Run("a stop keeps the patch", func(t *testing.T) {
		run := i.ask(1, "sh", "-c", "echo half > a.txt; sleep 800")
		i.until("it runs", 4*time.Minute, func() bool { return i.states(run)[string(domain.Running)] == 1 })
		time.Sleep(5 * time.Second)
		status, out := i.call("POST", "runs/"+run[0]+"/stop", nil)
		require.Less(t, status, 300, out)
		i.until("its end", 4*time.Minute, func() bool { return i.states(run)[string(domain.Interrupted)] == 1 })
		require.Contains(t, string(i.fetch("runs/"+run[0]+"/result/patch")), "+half")
	})

	t.Run("a new round while runs are placed", func(t *testing.T) {
		old := i.ask(3, "sleep", "60")
		i.until("they run", 5*time.Minute, func() bool { return i.states(old)[string(domain.Running)] == 3 })
		i.change(members.Change{NewRound: true})
		next := i.ask(1, "true")
		i.until("the next one ends well", 5*time.Minute, func() bool { return i.states(next)[string(domain.Completed)] == 1 })
		require.EqualValues(t, 2, shows(t).Round)
		i.until("the old ones end well", 5*time.Minute, func() bool { return i.states(old)[string(domain.Completed)] == 3 })
		seen.once(t, slices.Concat(old, next))
	})

	t.Run("a log that lost its last three entries", func(t *testing.T) {
		// With no room left the placements are the last entries.
		old := i.ask(6, "sleep", "240")
		i.until("they run", 6*time.Minute, func() bool { return i.states(old)[string(domain.Running)] == 6 })
		i.down()
		k := *work(t).Kube
		k.Namespace = home
		log, err := raftstore.Open(t.Context(), &k, clock.System{}, 2, raftstore.Patience)
		require.NoError(t, err)
		last, err := log.LastIndex()
		require.NoError(t, err)
		require.NoError(t, log.DeleteRange(last-2, last))
		log.Close()
		kubectl(t, "", "-n", home, "scale", deployment, "--replicas=2")
		i.until("the cluster shows it", 3*time.Minute, func() bool { return shows(t).WentBack })
		next := i.ask(1, "true")
		time.Sleep(30 * time.Second)
		require.Equal(t, 1, i.states(next)[string(domain.Queued)])
		require.Equal(t, 6, i.states(old)[string(domain.Running)], "what runs goes on")
		i.change(members.Change{NewRound: true})
		i.until("the next one ends well", 8*time.Minute, func() bool { return i.states(next)[string(domain.Completed)] == 1 })
		require.False(t, shows(t).WentBack)
		i.until("the old ones end well", 8*time.Minute, func() bool { return i.states(old)[string(domain.Completed)] == 6 })
		seen.once(t, slices.Concat(old, next))
	})
	// The next test does the work of the controller itself.
	i.down()
}

// How long one write of the log takes, in a namespace of its own.
func TestLog_OneWrite(t *testing.T) {
	k := *work(t).Kube
	k.Namespace = "measure"
	// The rule lets the account of the controller write nothing there.
	token := strings.TrimSpace(kubectl(t, "", "-n", "measure", "create", "token", "measure"))
	k.Token = func() (string, error) { return token, nil }
	stores, err := raftstore.Open(t.Context(), &k, clock.System{}, 1, raftstore.Patience)
	require.NoError(t, err)
	l, err := placement.Open(stores, ids.New("mem"), 1)
	require.NoError(t, err)
	defer l.Close()
	go func() {
		for range l.Committed() {
		}
	}()
	require.Eventually(t, l.IsLeader, time.Minute, 50*time.Millisecond)
	var took []time.Duration
	for range 200 {
		began := time.Now()
		_, err := l.Propose(placement.Entry{Kind: placement.Taken, Take: &placement.Run{ID: ids.New("run"), Owner: ids.New("usr"), Level: domain.LevelNormal}})
		require.NoError(t, err)
		took = append(took, time.Since(began))
	}
	slices.Sort(took)
	t.Logf("one write of the log: median %s, 95 of 100 below %s, longest %s", took[100].Round(100*time.Microsecond), took[190].Round(100*time.Microsecond), took[199].Round(100*time.Microsecond))
}
