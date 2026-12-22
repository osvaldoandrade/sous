package domain

import (
	"fmt"
	"strconv"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// TriggerInvoke is the type of the trigger of an invocation that another
// function started with cs.invoke. Its caller, that function, waits for the
// answer.
const TriggerInvoke = "invoke"

// MaxInvokeFunctions is how many functions capabilities.invoke may list.
const MaxInvokeFunctions = 64

// ManifestInvokeCaps are the functions of its tenant that a function may call
// with cs.invoke. Each is the name of a function in the namespace the caller
// runs in, or namespace/function for a function of another namespace. Any
// alias or version of a listed function may be called; a function that is
// not listed may not be called at all.
type ManifestInvokeCaps struct {
	Functions []string `json:"functions"`
}

// validate reports the first entry of c that names no function.
func (c *ManifestInvokeCaps) validate() error {
	if c.Functions == nil {
		return fmt.Errorf("invoke functions are required")
	}
	if len(c.Functions) > MaxInvokeFunctions {
		return fmt.Errorf("invoke functions exceed limit")
	}
	for _, entry := range c.Functions {
		namespace, function, qualified := strings.Cut(entry, "/")
		if !qualified {
			namespace, function = "", entry
		}
		if qualified && ValidateNamespace(namespace) != nil || ValidateFunction(function) != nil {
			return fmt.Errorf("invoke function %q is not a function or namespace/function", entry)
		}
	}
	return nil
}

// Allows reports whether a function running in callerNamespace, whose
// manifest grants c, may call function of namespace. A nil c allows
// nothing.
func (c *ManifestInvokeCaps) Allows(callerNamespace, namespace, function string) bool {
	if c == nil {
		return false
	}
	for _, entry := range c.Functions {
		listedNamespace, listedFunction, qualified := strings.Cut(entry, "/")
		if !qualified {
			listedNamespace, listedFunction = callerNamespace, entry
		}
		if listedNamespace == namespace && listedFunction == function {
			return true
		}
	}
	return false
}

// FunctionCall is what a function asks for when it calls another function of
// its tenant (cs.invoke): the namespace and the ref of the function, the
// event, and a timeout shorter than the function's own.
type FunctionCall struct {
	Namespace string `json:"namespace"`
	// Ref names the function and an alias or a version of it; neither is
	// the latest version.
	Ref   Ref `json:"ref"`
	Event any `json:"event"`
	// TimeoutMS, when positive, shortens the timeout of the called function
	// for this call.
	TimeoutMS int `json:"timeout_ms,omitempty"`
}

// ParseCallRef reads the ref of a call of cs.invoke:
// [namespace/]function[@alias|@version]. A namespace left out is
// callerNamespace; an alias and a version left out are the latest version.
// A ref that cannot be read fails with CS_VALIDATION_FAILED.
func ParseCallRef(text, callerNamespace string) (namespace string, ref Ref, err error) {
	invalid := func(why string) error {
		return cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf("cs.invoke: the ref %q %s: write function, namespace/function, and @alias or @version after it, such as billing/charge@prod", text, why))
	}
	name, selector, hasSelector := strings.Cut(text, "@")
	namespace, function, qualified := strings.Cut(name, "/")
	if !qualified {
		namespace, function = callerNamespace, name
	}
	if qualified && ValidateNamespace(namespace) != nil {
		return "", Ref{}, invalid("names no namespace")
	}
	if ValidateFunction(function) != nil {
		return "", Ref{}, invalid("names no function")
	}
	ref = Ref{Function: function}
	if !hasSelector {
		return namespace, ref, nil
	}
	if version, err := strconv.ParseInt(selector, 10, 64); err == nil {
		if version < 1 {
			return "", Ref{}, invalid("names no version: a version is a number from 1")
		}
		ref.Version = version
		return namespace, ref, nil
	}
	if selector == "" || ValidateAlias(selector) != nil {
		return "", Ref{}, invalid("names no alias")
	}
	ref.Alias = selector
	return namespace, ref, nil
}
