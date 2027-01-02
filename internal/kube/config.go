package kube

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"
)

type configFile struct {
	Current  string `yaml:"current-context"`
	Contexts []struct {
		Name string `yaml:"name"`
		Is   struct {
			Cluster string `yaml:"cluster"`
			User    string `yaml:"user"`
		} `yaml:"context"`
	} `yaml:"contexts"`
	Clusters []struct {
		Name string        `yaml:"name"`
		Is   configCluster `yaml:"cluster"`
	} `yaml:"clusters"`
	Users []struct {
		Name string     `yaml:"name"`
		Is   configUser `yaml:"user"`
	} `yaml:"users"`
}

type configCluster struct {
	Server    string `yaml:"server"`
	Authority string `yaml:"certificate-authority"`
	Data      string `yaml:"certificate-authority-data"`
	Name      string `yaml:"tls-server-name"`
	Insecure  bool   `yaml:"insecure-skip-tls-verify"`
	Proxy     string `yaml:"proxy-url"`
}

type configUser struct {
	Token     string      `yaml:"token"`
	TokenFile string      `yaml:"tokenFile"`
	Cert      string      `yaml:"client-certificate"`
	CertData  string      `yaml:"client-certificate-data"`
	Key       string      `yaml:"client-key"`
	KeyData   string      `yaml:"client-key-data"`
	Exec      *configExec `yaml:"exec"`
	Name      string      `yaml:"username"`
	Provider  any         `yaml:"auth-provider"`
}

type configExec struct {
	Version string   `yaml:"apiVersion"`
	Command string   `yaml:"command"`
	Args    []string `yaml:"args"`
	Env     []struct {
		Name  string `yaml:"name"`
		Value string `yaml:"value"`
	} `yaml:"env"`
}

// FromFile is the client of an administrator, whose credential is in a kubeconfig. An empty name means the current context.
func FromFile(path, name string) (*Client, error) {
	// What the file says can hold a credential, so no error quotes it.
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("the kubeconfig %s cannot be read", path)
	}
	var f configFile
	if yaml.Unmarshal(raw, &f) != nil {
		return nil, fmt.Errorf("the kubeconfig %s is not one", path)
	}
	if name == "" {
		name = f.Current
	}
	var cluster *configCluster
	var user *configUser
	for _, c := range f.Contexts {
		if c.Name != name {
			continue
		}
		for i := range f.Clusters {
			if f.Clusters[i].Name == c.Is.Cluster {
				cluster = &f.Clusters[i].Is
			}
		}
		for i := range f.Users {
			if f.Users[i].Name == c.Is.User {
				user = &f.Users[i].Is
			}
		}
	}
	if cluster == nil || user == nil {
		return nil, fmt.Errorf("the kubeconfig has no whole context %q", name)
	}
	at, err := url.Parse(cluster.Server)
	switch {
	case err != nil || at.Scheme != "https" || at.Host == "":
		return nil, errors.New("the server in the kubeconfig does not begin with https://")
	case cluster.Insecure:
		return nil, errors.New("the kubeconfig does not check the certificate of the server")
	case user.Name != "" || user.Provider != nil:
		return nil, errors.New("the kubeconfig has a kind of credential that the cluster no longer knows; use a token, a certificate or exec")
	}
	beside := func(file, data string) ([]byte, error) {
		if data != "" {
			return base64.StdEncoding.DecodeString(data)
		}
		if file == "" {
			return nil, nil
		}
		return os.ReadFile(nextTo(path, file))
	}
	authority, err := beside(cluster.Authority, cluster.Data)
	if err != nil {
		return nil, errors.New("the certificate of the cluster in the kubeconfig cannot be read")
	}
	trust := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cluster.Name}
	if authority != nil {
		trust.RootCAs = x509.NewCertPool()
		if !trust.RootCAs.AppendCertsFromPEM(authority) {
			return nil, errors.New("the certificate of the cluster in the kubeconfig is none")
		}
	}
	proxy := http.ProxyFromEnvironment
	if cluster.Proxy != "" {
		to, err := url.Parse(cluster.Proxy)
		if err != nil {
			return nil, errors.New("the proxy in the kubeconfig is not an address")
		}
		proxy = http.ProxyURL(to)
	}
	web := func(t *tls.Config) *http.Client {
		return &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{Proxy: proxy, TLSClientConfig: t, ForceAttemptHTTP2: true, IdleConnTimeout: 90 * time.Second},
			// The credential goes to this server and to no other.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	c := &Client{Server: strings.TrimSuffix(cluster.Server, "/"), Authority: authority, Bare: web(trust)}
	mine := trust.Clone()
	certificate, err1 := beside(user.Cert, user.CertData)
	key, err2 := beside(user.Key, user.KeyData)
	if err := errors.Join(err1, err2); err != nil {
		return nil, errors.New("the certificate of the user in the kubeconfig cannot be read")
	}
	if certificate != nil {
		pair, err := tls.X509KeyPair(certificate, key)
		if err != nil {
			return nil, errors.New("the certificate of the user in the kubeconfig and its key do not fit")
		}
		mine.Certificates = []tls.Certificate{pair}
	}
	c.Token = func() (string, error) { return user.Token, nil }
	switch {
	case user.TokenFile != "":
		c.Token = func() (string, error) {
			b, err := os.ReadFile(nextTo(path, user.TokenFile))
			return strings.TrimSpace(string(b)), err
		}
	case user.Exec != nil:
		p := &plugin{exec: *user.Exec, beside: path}
		c.Token = func() (string, error) { is, err := p.get(); return is.Token, err }
		mine.GetClientCertificate = p.certificate
	}
	c.HTTP = web(mine)
	return c, nil
}

// nextTo finds a file that a kubeconfig names, which is beside it unless the name is a whole path.
func nextTo(config, file string) string {
	if filepath.IsAbs(file) {
		return file
	}
	return filepath.Join(filepath.Dir(config), file)
}

// plugin is a program that gives the credential, as the large clouds have one.
type plugin struct {
	exec   configExec
	beside string

	mu  sync.Mutex
	has given
}

type given struct {
	Token string     `json:"token"`
	Cert  string     `json:"clientCertificateData"`
	Key   string     `json:"clientKeyData"`
	Until *time.Time `json:"expirationTimestamp"`
}

func (p *plugin) get() (given, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if (p.has.Token != "" || p.has.Cert != "") && (p.has.Until == nil || time.Now().Add(time.Minute).Before(*p.has.Until)) {
		return p.has, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	command := p.exec.Command
	if strings.ContainsRune(command, filepath.Separator) {
		command = nextTo(p.beside, command)
	}
	info, err := json.Marshal(map[string]any{"apiVersion": p.exec.Version, "kind": "ExecCredential", "spec": map[string]bool{"interactive": false}})
	if err != nil {
		return given{}, err
	}
	run := exec.CommandContext(ctx, command, p.exec.Args...) //nolint:gosec // The administrator's own kubeconfig names it, as for kubectl.
	run.Env, run.Stderr = append(os.Environ(), "KUBERNETES_EXEC_INFO="+string(info)), os.Stderr
	for _, e := range p.exec.Env {
		run.Env = append(run.Env, e.Name+"="+e.Value)
	}
	said, err := run.Output()
	var out struct {
		Status given `json:"status"`
	}
	if err != nil || json.Unmarshal(said, &out) != nil || out.Status.Token == "" && out.Status.Cert == "" {
		return given{}, fmt.Errorf("the program %s of the kubeconfig gave no credential", p.exec.Command)
	}
	p.has = out.Status
	return p.has, nil
}

func (p *plugin) certificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	is, err := p.get()
	if err != nil || is.Cert == "" {
		return &tls.Certificate{}, err
	}
	pair, err := tls.X509KeyPair([]byte(is.Cert), []byte(is.Key))
	return &pair, err
}
