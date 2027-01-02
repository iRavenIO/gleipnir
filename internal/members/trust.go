// Package members says who the members are: the clusters whose controllers joined, each confirmed by a change that an
// administrator signed. Whoever needs to know checks the signatures from the keys that were set at the install, and
// believes no row and no answer of the API for it.
package members

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Protocol is the number of the calls between a controller and the installation.
const Protocol = 1

// WordLife is how long a word to join is good.
const WordLife = time.Hour

const (
	wordPrefix = "gjw_"
	keyPrefix  = "gmk_"
	mostKeys   = 20
)

// Trust is what the installation was given at its install, and what each cluster gets inside the word of its join. Neither
// the API nor its database can change it.
type Trust struct {
	Installation string `json:"installation"`
	// ListKey is the thumbprint of the key that signs the list of members.
	ListKey string `json:"list_key"`
	// Administrators are the public keys that may sign a change, until a signed change names others.
	Administrators []string `json:"administrators"`
	// Checkpoint is a point that every list must pass. Without one, whoever holds a key that was taken away, and can
	// write the stored changes, can begin them anew from the keys above.
	Checkpoint *Checkpoint `json:"checkpoint,omitempty"`
}

// Checkpoint names the changes up to a version, by one digest over all of them.
type Checkpoint struct {
	Version int64  `json:"version"`
	Digest  string `json:"digest"`
}

var digestForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

var (
	idForm  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	keyForm = regexp.MustCompile(`^[A-Za-z0-9+/=_-]{16,512}$`)
)

func (t Trust) check() error {
	switch {
	case !idForm.MatchString(t.Installation):
		return errors.New("installation is not an id")
	case !ListKeyAllowed(t.ListKey):
		return errors.New("list_key is not the thumbprint of a key")
	case !administratorsAllowed(t.Administrators):
		return errors.New("administrators are not 1 to 20 different public keys")
	case t.Checkpoint != nil && (t.Checkpoint.Version < 1 || !digestForm.MatchString(t.Checkpoint.Digest)):
		return errors.New("checkpoint is not a version and a digest")
	}
	return nil
}

func administratorsAllowed(keys []string) bool {
	seen := map[string]bool{}
	for _, k := range keys {
		if seen[k] || !ValidKey(k) {
			return false
		}
		seen[k] = true
	}
	return len(keys) > 0 && len(keys) <= mostKeys
}

// ValidKey tells whether k is the text of an Ed25519 public key.
func ValidKey(k string) bool {
	b, err := base64.StdEncoding.Strict().DecodeString(k)
	return err == nil && len(b) == ed25519.PublicKeySize && base64.StdEncoding.EncodeToString(b) == k
}

func strict(b []byte, v any) error {
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.More() {
		return errors.New("something follows")
	}
	return nil
}

// ReadTrust reads the file that was made at the install.
func ReadTrust(file string) (*Trust, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, errors.New("the file with the keys of the administrators cannot be read")
	}
	var t Trust
	if err := strict(b, &t); err != nil {
		return nil, errors.New("the file with the keys of the administrators is not the JSON it should be")
	}
	if err := t.check(); err != nil {
		return nil, errors.New("the file with the keys of the administrators: " + err.Error())
	}
	return &t, nil
}

// joining is what a controller signs with the key of its cluster when it joins, so that nobody joins with the public keys
// of another.
func joining(word, address, version string, corePin []string) []byte {
	return []byte(strings.Join(append([]string{"gleipnir member join v1", Hash(word), address, version}, Pin(corePin)...), "\n"))
}

// SignJoin signs a join.
func SignJoin(key ed25519.PrivateKey, word, address, version string, corePin []string) string {
	return base64.StdEncoding.EncodeToString(ed25519.Sign(key, joining(word, address, version, corePin)))
}

// JoinSigned tells whether the holder of the key signed this join.
func JoinSigned(publicKey, signature, word, address, version string, corePin []string) bool {
	key, err := base64.StdEncoding.Strict().DecodeString(publicKey)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return false
	}
	b, err := base64.StdEncoding.Strict().DecodeString(signature)
	return err == nil && ed25519.Verify(key, joining(word, address, version, corePin), b)
}

func secret(prefix string) string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return prefix + base64.RawURLEncoding.EncodeToString(b)
}

// Hash is what the tables keep of a word or of a key.
func Hash(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// NewKey makes the key by which a member names itself.
func NewKey() string { return secret(keyPrefix) }

// NewWord makes a word: a secret, and the trust of the installation for the controller. The tables keep only the hash.
func (t Trust) NewWord() (word, hash string, err error) {
	b, err := json.Marshal(t)
	if err != nil {
		return "", "", err
	}
	s := secret(wordPrefix)
	return s + "." + base64.RawURLEncoding.EncodeToString(b), Hash(s), nil
}

// WordHash gives the hash of the secret in a word, or nothing when it is no word.
func WordHash(word string) string {
	s, _, ok := strings.Cut(word, ".")
	if !ok || !strings.HasPrefix(s, wordPrefix) {
		return ""
	}
	return Hash(s)
}

// ReadWord gives the trust inside a word. A controller believes it once an administrator has compared the fingerprint.
func ReadWord(word string) (Trust, error) {
	var t Trust
	_, rest, _ := strings.Cut(word, ".")
	b, err := base64.RawURLEncoding.Strict().DecodeString(rest)
	if err == nil {
		err = strict(b, &t)
	}
	if err == nil {
		err = t.check()
	}
	if err != nil {
		return Trust{}, errors.New("this is no word to join")
	}
	return t, nil
}

// Pin puts the public keys of a core into the one order in which they are compared.
func Pin(keys []string) []string {
	out := slices.Clone(keys)
	slices.Sort(out)
	return slices.Compact(out)
}

// PinAllowed tells whether these can be the public keys of a core.
func PinAllowed(keys []string) bool {
	return len(keys) > 0 && len(keys) <= mostKeys && !slices.ContainsFunc(keys, func(k string) bool { return !keyForm.MatchString(k) })
}

// Fingerprint is what an administrator compares: the member's public key, the public keys of its core, and all that the
// word told the controller to trust. A word that somebody changed on its way gives another one.
func (t Trust) Fingerprint(publicKey string, corePin []string) string {
	administrators := slices.Clone(t.Administrators)
	slices.Sort(administrators)
	b, _ := json.Marshal([]any{"gleipnir member v1", publicKey, Pin(corePin), t.Installation, t.ListKey, administrators, t.Checkpoint})
	sum := sha256.Sum256(b)
	text := hex.EncodeToString(sum[:])
	var parts []string
	for i := 0; i < len(text); i += 8 {
		parts = append(parts, text[i:i+8])
	}
	return strings.Join(parts, "-")
}
