package kube

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// AccountFiles is where a pod finds the credential of its account.
const AccountFiles = "/var/run/secrets/kubernetes.io/serviceaccount"

// InPod is the client of a pod for the cluster that it runs in.
func InPod(files string, env func(string) string) (*Client, error) {
	host, port := env("KUBERNETES_SERVICE_HOST"), env("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("this program does not run in a cluster")
	}
	authority, err := os.ReadFile(filepath.Join(files, "ca.crt"))
	if err != nil {
		return nil, errors.New("the certificate of the cluster cannot be read")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(authority) {
		return nil, errors.New("the certificate of the cluster is none")
	}
	namespace, err := os.ReadFile(filepath.Join(files, "namespace"))
	if err != nil {
		return nil, errors.New("the namespace of this pod cannot be read")
	}
	return &Client{Server: "https://" + net.JoinHostPort(host, port), Namespace: strings.TrimSpace(string(namespace)), Authority: authority,
		// The credential goes to this server and to no other.
		HTTP: &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
			ForceAttemptHTTP2: true, IdleConnTimeout: 90 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		Token: func() (string, error) {
			b, err := os.ReadFile(filepath.Join(files, "token"))
			return strings.TrimSpace(string(b)), err
		}}, nil
}
