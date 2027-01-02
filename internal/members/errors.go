package members

import "github.com/iRavenIO/odin/pkg/errs"

func init() {
	errs.Register("members_not_set_up", 503, "The installation has no keys of administrators yet, so no cluster can join.")
	errs.Register("word_refused", 403, "This word lets nobody join: it is unknown, used or too old.")
	errs.Register("protocol_too_old", 426, "The controller speaks an older protocol. Upgrade it.")
	errs.Register("member_unknown", 401, "No member has this key.")
	errs.Register("member_not_confirmed", 403, "The member is not confirmed, or it is gone.")
	errs.Register("change_not_signed", 403, "The change is not signed by a known administrator.")
	errs.Register("change_too_late", 409, "The members have changed since this change was made.")
	errs.Register("change_refused", 400, "The change breaks a rule.")
	errs.Register("list_not_signed", 503, "No list of the members is signed yet, or none for this member.")
	errs.Register("key_not_signed", 403, "The new key is not signed with the key that the member has.")
	errs.Register("one_member_only", 409, "Another cluster is a member, and this version works with one.")
}
