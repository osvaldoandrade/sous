package tikti

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// AccountsPath is where Tikti signs accounts in and exchanges a sign-in for
// access tokens, relative to its issuer URL.
const AccountsPath = "/v1/accounts"

const (
	// limitedWait is how long Tikti's limits on sign-ins and exchanges last
	// when its answer does not say.
	limitedWait = time.Minute
	// refusedWait spaces the attempts with an account or a request that
	// Tikti refuses: every sign-in with a wrong password counts towards the
	// lock of the account.
	refusedWait = 5 * time.Minute
)

// AccountRefusedError is Tikti's answer to an account it does not sign in,
// or to an exchange it does not allow that account.
type AccountRefusedError struct{ Reason string }

func (e *AccountRefusedError) Error() string { return "Tikti refused the account: " + e.Reason }

// Wait is how long to leave Tikti alone with this account.
func (e *AccountRefusedError) Wait() time.Duration { return refusedWait }

// OtherTenantError says that the token Tikti issued for an account is of
// another tenant than the one it was asked for.
type OtherTenantError struct{ Tenant string }

func (e *OtherTenantError) Error() string {
	return "the account belongs to another tenant than " + e.Tenant
}

// Wait is how long to leave Tikti alone with this account.
func (e *OtherTenantError) Wait() time.Duration { return refusedWait }

// LimitedError says that Tikti takes no more sign-ins or exchanges of an
// account for now. Tikti allows a few of each in a minute.
type LimitedError struct {
	// What Tikti limited: "sign-ins" or "token exchanges".
	What string
	// After is how long Tikti asks to wait.
	After time.Duration
}

func (e *LimitedError) Error() string {
	return fmt.Sprintf("Tikti allows no more %s for now; the next one is tried in %s", e.What, e.After.Round(time.Second))
}

// Wait is how long Tikti asks to wait.
func (e *LimitedError) Wait() time.Duration { return e.After }

// Account gets access tokens for an account of a tenant in Tikti: it signs
// the account in (POST <accounts>/signInWithPassword) and exchanges the
// sign-in for a token of an audience (POST <accounts>/token/exchange). That
// is the one way to a token with the claim eventTypes, which codeQ asks of
// its workers: the token of an API key carries none.
//
// The tokens list the event types in use (Use). A token is renewed before it
// expires, while calls go on using it.
type Account struct {
	// AccountsURL is Tikti's accounts API: <issuer>/v1/accounts.
	AccountsURL string
	Client      *http.Client
	Now         func() time.Time
	// APIKey returns the API key of the Tikti installation, which Tikti asks
	// of whoever signs in or exchanges a sign-in. It is read again for every
	// new token.
	APIKey func(ctx context.Context) (string, error)
	// Credential returns the e-mail address and the password of the account,
	// as "address:password". It is read again for every sign-in, so a
	// changed password is picked up without a restart.
	Credential func(ctx context.Context) (string, error)
	// Tenant returns the tenant the tokens are for. The account belongs to
	// it: a token of another tenant is not used (OtherTenantError).
	Tenant func(ctx context.Context) (string, error)
	// Audience and Scopes are those of the tokens.
	Audience string
	Scopes   []string

	once   sync.Once
	tokens Tokens

	mu sync.Mutex
	// used counts the users of each event type, and listed are the event
	// types of the token in hand.
	used   map[string]int
	listed []string
	// identity is the sign-in, kept for the exchanges of its first half.
	identity      string
	identityUntil time.Time
}

func (a *Account) cache() *Tokens {
	a.once.Do(func() {
		a.tokens.Now = func() time.Time { return a.Now() }
		a.tokens.Issue = a.issue
	})
	return &a.tokens
}

// Use says that the tokens have to list these event types, until the
// returned function is called.
func (a *Account) Use(eventTypes ...string) (done func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.used == nil {
		a.used = map[string]int{}
	}
	for _, e := range eventTypes {
		a.used[e]++
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			for _, e := range eventTypes {
				if a.used[e]--; a.used[e] <= 0 {
					delete(a.used, e)
				}
			}
		})
	}
}

// Token returns an access token that has not expired and lists eventTypes,
// which are in use.
func (a *Account) Token(ctx context.Context, eventTypes ...string) (string, error) {
	// A token that another caller asked for may not list what this one
	// needs: the second one does.
	for range 2 {
		if !a.lists(eventTypes) {
			a.cache().Forget()
		}
		token, err := a.cache().Token(ctx)
		if err != nil {
			return "", err
		}
		if a.lists(eventTypes) {
			return token, nil
		}
	}
	return "", cserrors.New(cserrors.CSIdentityUnavailable, "Tikti issued no token for "+strings.Join(eventTypes, ", "))
}

// Replace reports whether a call that was refused with this token is worth
// repeating with another one.
func (a *Account) Replace(refused string) bool { return a.cache().Replace(refused) }

// lists reports whether the token in hand lists the event types.
func (a *Account) lists(eventTypes []string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range eventTypes {
		if !slices.Contains(a.listed, e) {
			return false
		}
	}
	return true
}

func (a *Account) issue(ctx context.Context) (string, time.Duration, error) {
	tenant, err := a.Tenant(ctx)
	if err != nil {
		return "", 0, err
	}
	apiKey, err := a.APIKey(ctx)
	if err != nil {
		return "", 0, err
	}
	identity, err := a.signedIn(ctx, apiKey)
	if err != nil {
		return "", 0, err
	}
	a.mu.Lock()
	eventTypes := make([]string, 0, len(a.used))
	for e := range a.used {
		eventTypes = append(eventTypes, e)
	}
	a.mu.Unlock()
	slices.Sort(eventTypes)
	token, lifetime, err := a.exchange(ctx, apiKey, identity, tenant, eventTypes)
	if err != nil {
		return "", 0, err
	}
	// A tenant can name any account as its own. One of another tenant would
	// reach that tenant's queues.
	if issuedFor, err := TokenTenant(token); err != nil {
		return "", 0, err
	} else if issuedFor != tenant {
		return "", 0, &OtherTenantError{Tenant: tenant}
	}
	a.mu.Lock()
	a.listed = eventTypes
	a.mu.Unlock()
	return token, lifetime, nil
}

// signedIn returns the token of a sign-in. Tikti gives a token no longer
// than the sign-in behind it has left, and allows few sign-ins in a minute:
// one sign-in serves the exchanges of the first half of its time.
func (a *Account) signedIn(ctx context.Context, apiKey string) (string, error) {
	a.mu.Lock()
	identity, until := a.identity, a.identityUntil
	a.mu.Unlock()
	if identity != "" && a.Now().Before(until) {
		return identity, nil
	}
	credential, err := a.Credential(ctx)
	if err != nil {
		return "", err
	}
	email, password, ok := strings.Cut(credential, ":")
	if email = strings.TrimSpace(email); !ok || email == "" || password == "" {
		return "", &AccountRefusedError{Reason: "the credential is not an e-mail address and a password, as address:password"}
	}
	var answer struct {
		IDToken   string `json:"idToken"`
		ExpiresIn int    `json:"expiresIn"`
	}
	request := map[string]any{"email": email, "password": password, "returnSecureToken": true}
	if err := a.post(ctx, apiKey, "/signInWithPassword", "sign-ins", request, &answer); err != nil {
		return "", err
	}
	if answer.IDToken == "" || answer.ExpiresIn <= 0 {
		return "", cserrors.New(cserrors.CSIdentityUnavailable, "Tikti answered a sign-in without a token")
	}
	a.mu.Lock()
	a.identity = answer.IDToken
	a.identityUntil = a.Now().Add(time.Duration(answer.ExpiresIn) * time.Second / 2)
	a.mu.Unlock()
	return answer.IDToken, nil
}

func (a *Account) exchange(ctx context.Context, apiKey, identity, tenant string, eventTypes []string) (string, time.Duration, error) {
	var answer struct {
		AccessToken string `json:"accessToken"`
		ExpiresIn   int    `json:"expiresIn"`
	}
	request := map[string]any{
		"idToken": identity, "audience": a.Audience, "scopes": a.Scopes, "eventTypes": eventTypes, "tenantId": tenant,
	}
	err := a.post(ctx, apiKey, "/token/exchange", "token exchanges", request, &answer)
	if err != nil {
		// Tikti may have ended the sign-in it refuses. The next attempt
		// signs in again.
		var refused *AccountRefusedError
		if errors.As(err, &refused) {
			a.mu.Lock()
			a.identity = ""
			a.mu.Unlock()
		}
		return "", 0, err
	}
	if answer.AccessToken == "" || answer.ExpiresIn <= 0 {
		return "", 0, cserrors.New(cserrors.CSIdentityUnavailable, "Tikti answered a token exchange without a token")
	}
	return answer.AccessToken, time.Duration(answer.ExpiresIn) * time.Second, nil
}

// post sends one request to the accounts API and reads its answer into out.
// what names the requests that Tikti limits, in the error of a limit.
func (a *Account) post(ctx context.Context, apiKey, path, what string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	target := strings.TrimRight(a.AccountsURL, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", apiKey)
	resp, err := a.Client.Do(req)
	if err != nil {
		return cserrors.Wrap(cserrors.CSIdentityUnavailable, "ask Tikti for the token of an account", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenBytes))
	if err != nil {
		return cserrors.Wrap(cserrors.CSIdentityUnavailable, "read Tikti's answer about an account", err)
	}
	var problem struct {
		Error string `json:"error"`
	}
	switch status := resp.StatusCode; {
	case status == http.StatusOK:
		if err := json.Unmarshal(raw, out); err != nil {
			return cserrors.Wrap(cserrors.CSIdentityUnavailable, "decode Tikti's answer about an account", err)
		}
		return nil
	case status == http.StatusTooManyRequests:
		after := limitedWait
		if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds > 0 {
			after = time.Duration(seconds) * time.Second
		}
		return &LimitedError{What: what, After: after}
	case status >= 400 && status < 500:
		_ = json.Unmarshal(raw, &problem)
		reason := strings.TrimSpace(problem.Error)
		if reason == "" {
			reason = "status " + strconv.Itoa(status)
		}
		return &AccountRefusedError{Reason: reason}
	default:
		return cserrors.New(cserrors.CSIdentityUnavailable, fmt.Sprintf("Tikti answered %d about an account", status))
	}
}
