package domain

import (
	"regexp"
	"slices"

	"github.com/iRavenIO/odin/pkg/errs"
)

func init() {
	errs.Register("place_not_ready", 409, "The place lacks something that runs need.")
	errs.Register("image_unavailable", 409, "No place offers this image.")
}

var imageForm = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

// ImageAllowed tells whether a text can be the name of an image. It is never an address: what a name means is the word of the
// administrator of the cluster.
func ImageAllowed(name string) bool { return imageForm.MatchString(name) }

// MostImages is how many names a place may tell.
const MostImages = 200

// ImageNames are the images of a place. One that told none has ImageStandard alone.
func (o Offer) ImageNames() []string {
	if o.Images == nil {
		return []string{ImageStandard}
	}
	return o.Images
}

// HasImage tells whether a place has an image.
func (o Offer) HasImage(name string) bool { return slices.Contains(o.ImageNames(), name) }
