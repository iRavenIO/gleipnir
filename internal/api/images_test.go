package api

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/gleipnir/internal/domain"
	"github.com/iRavenIO/odin/pkg/ids"
)

// inImage is the body of a run in an image, at a place or anywhere.
func inImage(name, place string) string {
	body := strings.Replace(hi, `"image":"standard"`, `"image":"`+name+`"`, 1)
	if place != "" {
		body = strings.Replace(body, `{"kind"`, `{"place":"`+place+`","kind"`, 1)
	}
	return body
}

func (m *controller) has(images ...string) {
	m.c.t.Helper()
	require.Empty(m.c.t, m.ask("POST", "call", map[string]any{"protocol": 1, "members": 1, "images": append([]string{}, images...)}, nil))
}

func TestImage_OnlyWhatAPlaceOffers(t *testing.T) {
	c := openClusters(t)
	one, _ := c.controller(true)
	refused := func(name, place string) {
		t.Helper()
		e := c.refused("image_unavailable", 409, c.me, "POST", runs, ids.New("idm"), inImage(name, place))
		require.Equal(t, map[string]any{"image": name}, e["details"])
	}

	// A member that told nothing has the standard image alone.
	refused("python", "")
	c.ask(c.me, 1, hi)

	one.has("standard", "python")
	_, out := c.call(c.me, "GET", membersPath, "", "")
	require.Equal(t, []any{"standard", "python"}, out["members"].([]any)[0].(map[string]any)["images"])
	status, made := c.call(c.me, "POST", runs, "python", inImage("python", ""))
	require.Equal(t, 201, status, made)
	require.Equal(t, "python", made["image"])
	refused("other", "")

	refused("other", one.id)
	status, made = c.call(c.me, "POST", runs, "there", inImage("python", one.id))
	require.Equal(t, 201, status, made)

	// What is taken from the policy is refused from the next call on. The run that is there keeps its image.
	one.has("standard")
	refused("python", "")
	status, again := c.call(c.me, "POST", runs, "there", inImage("python", one.id))
	require.Equal(t, []any{201, made["id"]}, []any{status, again["id"]})
	one.has()
	refused("standard", "")
}

func TestImage_Names(t *testing.T) {
	c := openClusters(t)
	m, _ := c.controller(true)
	for _, name := range []string{"ghcr.io/a/b", "a:1", "A"} {
		e := c.refused("invalid_request", 400, c.me, "POST", runs, ids.New("idm"), inImage(name, ""))
		require.Equal(t, map[string]any{"field": "image"}, e["details"])
		require.Equal(t, "invalid_request", m.ask("POST", "call", map[string]any{"protocol": 1, "members": 1, "images": []string{name}}, nil))
	}
	require.Equal(t, "invalid_request", m.ask("POST", "call", map[string]any{"protocol": 1, "members": 1, "images": make([]string, domain.MostImages+1)}, nil))
}
