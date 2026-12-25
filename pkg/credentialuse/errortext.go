package credentialuse

import (
	"fmt"

	"github.com/krateo-platformops/plumbing/kubeutil/errortext"
)

// publicText is err as every log line, event and status text of this package
// shows it: the same public text the runtime shows (errortext.PublicText), for a
// request about an unknown object. No log line, event or status text here is made of err.Error(); the one
// that reads it, policyParamsMissing, decides by it and shows nothing of it.
func publicText(err error) string {
	return errortext.PublicText(err, errortext.Object{}, "")
}

// said is an error whose public text is text, which tells a person what to do:
// it is made of fixed words and of names that this process chose or checked (a
// group and resource of ours, the index's own name, an option's value) and of
// names of Kubernetes objects; the value of a field of an object and a message
// of a server aren't in it. orig, which may be nil, is
// the original: it isn't shown; errors.Is and errors.As still find it.
func said(text string, orig error) error {
	return errortext.NewError(text, orig)
}

// instruct adds words that tell a person what to do to err, as errortext.With
// does, but for words that hold a checked name: the public text is the words,
// ": ", and the public text of err (a code and reason, for a server's answer).
// The words are fixed, or made of names of the kinds said() allows.
func instruct(words string, err error) error {
	if err == nil {
		return nil
	}
	return errortext.NewError(words+": "+publicText(err), err)
}

// saidf is said(fmt.Sprintf(format, args...), nil): every argument is a name or
// a number this process chose or checked.
func saidf(format string, args ...any) error {
	return said(fmt.Sprintf(format, args...), nil)
}

// errNeedDynamic and errNeedClients are fixed words.
var (
	errNeedDynamic      error = errortext.New("credential-use: Clients.Dynamic is required")
	errNeedClients      error = errortext.New("credential-use: Clients.Metadata, Clients.Dynamic and Clients.Mapper are required")
	errNeedMetadata     error = errortext.New("credential-use: Clients.Metadata is required")
	errInformersRunning error = errortext.New("credential-use: the informers are already running")
)
