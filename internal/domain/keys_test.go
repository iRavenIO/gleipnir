package domain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func aKey(name string) GivenKey {
	return GivenKey{Key: Key{Name: name, Variable: strings.ToUpper(name) + "_KEY", Host: name + ".example.com", Paths: []string{"/v1/messages"}}, Value: "a-word-for-a-test"}
}

func withKeys(keys ...GivenKey) Request {
	return Request{Kind: KindCommand, Image: ImageStandard, Command: []string{"true"}, Limits: Limits{TimeSeconds: 60}, Keys: keys}
}

func TestKeys_WhatIsLeftOut(t *testing.T) {
	keys := []GivenKey{aKey("model"), aKey("other"), aKey("third")}
	keys[1].Header, keys[1].Methods = "x-api-key", []string{"POST"}
	keys[2].Prefix = "token "
	require.Empty(t, withKeys(keys...).Check(false))
	require.Equal(t, "authorization", keys[0].Header)
	require.Equal(t, "Bearer ", keys[0].Prefix)
	require.Equal(t, []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"}, keys[0].Methods)
	require.Equal(t, "x-api-key", keys[1].Header)
	require.Empty(t, keys[1].Prefix, "only the usual header has a usual prefix")
	require.Equal(t, []string{"POST"}, keys[1].Methods)
	require.Equal(t, "token ", keys[2].Prefix)
}

func TestKeys_Refused(t *testing.T) {
	for field, changes := range map[string][]func(*GivenKey){
		"name": {func(k *GivenKey) { k.Name = "" }, func(k *GivenKey) { k.Name = "Model" }, func(k *GivenKey) { k.Name = "installation" }, func(k *GivenKey) { k.Name = "first" }},
		"variable": {func(k *GivenKey) { k.Variable = "" }, func(k *GivenKey) { k.Variable = "A-B" }, func(k *GivenKey) { k.Variable = "ODIN_TOKEN" },
			func(k *GivenKey) { k.Variable = "FIRST_KEY" }},
		"host": {func(k *GivenKey) { k.Host = "" }, func(k *GivenKey) { k.Host = "*.example.com" }, func(k *GivenKey) { k.Host = "10.0.0.1" },
			func(k *GivenKey) { k.Host = "https://a.example.com" }, func(k *GivenKey) { k.Host = "A.example.com" }, func(k *GivenKey) { k.Host = "localhost" },
			func(k *GivenKey) { k.Host = "a.localhost" }, func(k *GivenKey) { k.Host = "first.example.com" }},
		"header":  {func(k *GivenKey) { k.Header = "X-Api-Key" }, func(k *GivenKey) { k.Header = "host" }, func(k *GivenKey) { k.Header = "a b" }},
		"prefix":  {func(k *GivenKey) { k.Prefix = "a\r\nb" }, func(k *GivenKey) { k.Prefix = "{secret}" }, func(k *GivenKey) { k.Prefix = strings.Repeat("a", 33) }},
		"methods": {func(k *GivenKey) { k.Methods = []string{"post"} }, func(k *GivenKey) { k.Methods = []string{"CONNECT"} }},
		"paths": {func(k *GivenKey) { k.Paths = nil }, func(k *GivenKey) { k.Paths = []string{"v1"} }, func(k *GivenKey) { k.Paths = []string{"/a b"} },
			func(k *GivenKey) { k.Paths = []string{"/a*"} }, func(k *GivenKey) { k.Paths = []string{"/**/a"} }, func(k *GivenKey) { k.Paths = []string{"//a"} },
			func(k *GivenKey) { k.Paths = make([]string, 65) }},
		"value": {func(k *GivenKey) { k.Value = "" }, func(k *GivenKey) { k.Value = "1234567" }, func(k *GivenKey) { k.Value = "a-word-for-a-test\n" },
			func(k *GivenKey) { k.Value = "two words" }, func(k *GivenKey) { k.Value = strings.Repeat("a", 16385) }, func(k *GivenKey) { k.Value = "passwörter" }},
	} {
		for i, change := range changes {
			k := aKey("second")
			change(&k)
			require.Equal(t, "keys[1]."+field, withKeys(aKey("first"), k).Check(false), "%s %d", field, i)
		}
	}
	require.Equal(t, "keys", withKeys(make([]GivenKey, 9)...).Check(false))
	for _, p := range []string{"/", "/**", "/v1/*", "/v1/*/messages", "/v1/files/**", "/v1/"} {
		k := aKey("first")
		k.Paths = []string{p}
		require.Empty(t, withKeys(k).Check(false), p)
	}
}

func TestKeys_OfAChild(t *testing.T) {
	named := func(name string) GivenKey { return GivenKey{Key: Key{Name: name}} }
	require.Empty(t, withKeys(named("model")).Check(true))
	require.Equal(t, "keys[0].value", withKeys(GivenKey{Key: Key{Name: "model"}, Value: "a-word-for-a-test"}).Check(true))
	require.Equal(t, "keys[0].host", withKeys(aKey("model")).Check(true), "the rule is that of the parent")
	require.Equal(t, "keys[1].name", withKeys(named("model"), named("model")).Check(true))

	parent := Run{Keys: []Key{aKey("model").filled().Key, aKey("other").filled().Key}}
	again := named("model")
	again.Variable = "MINE"
	got, field := parent.PassOn([]GivenKey{again})
	require.Empty(t, field)
	want := parent.Keys[0]
	want.Variable = "MINE"
	require.Equal(t, []Key{want}, got)
	_, field = parent.PassOn([]GivenKey{named("model"), named("third")})
	require.Equal(t, "keys[1].name", field)
	again.Variable = "OTHER_KEY"
	_, field = parent.PassOn([]GivenKey{again, named("other")})
	require.Equal(t, "keys[1].variable", field)
}
