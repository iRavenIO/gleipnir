package members

import (
	"context"
	"errors"
	"time"

	"github.com/iRavenIO/odin/pkg/signed"
)

const (
	// TokenHolds is how long a token is good, and TokenEvery how often a member gets a new one.
	TokenHolds = 24 * time.Hour
	TokenEvery = time.Hour

	// Speak is the one purpose of a token.
	Speak = "speak to other controllers"
)

// ErrToken says that a token does not let its holder speak.
var ErrToken = errors.New("the token does not let this member speak to other controllers")

// Token lets one member with one key speak to other controllers. It gives no right at the installation and none on a cluster.
type Token struct {
	Member string `json:"member"`
	// Key is the hash of the member's public key.
	Key     string `json:"key"`
	Purpose string `json:"purpose"`
	From    int64  `json:"from"`
	Until   int64  `json:"until"`
}

// NewToken is the token of a member from now on.
func NewToken(e Entry, now time.Time) Token {
	return Token{Member: e.ID, Key: Hash(e.PublicKey), Purpose: Speak, From: now.Unix(), Until: now.Add(TokenHolds).Unix()}
}

// Speaks asks whether the side of a connection that proved it holds publicKey is the member that the token names, and may speak.
func (h Held) Speaks(ctx context.Context, token []byte, key signed.JWK, publicKey string, now time.Time) (Entry, error) {
	var t Token
	if err := genuine(ctx, token, TokenType, h.List.installation, h.List.ListKey, key, &t); err != nil {
		return Entry{}, errors.Join(ErrToken, err)
	}
	if t.Purpose != Speak || t.Key != Hash(publicKey) || t.From > now.Add(ahead).Unix() || !now.Before(time.Unix(t.Until, 0)) || !h.Key(t.Member, publicKey, now) {
		return Entry{}, ErrToken
	}
	return h.List.Members[t.Member], nil
}
