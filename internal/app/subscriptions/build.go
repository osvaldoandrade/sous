package subscriptions

import (
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// MaxConcurrencyCap bounds the messages in flight of an unordered
// subscription. Tenants can ask for any value up to it; values above it are
// clamped at create time. The cap is intentionally small for v0.1: see
// wiki/Event-Sources-codeQ-Topics.md ("Subscription triggers") for the
// design rationale.
const MaxConcurrencyCap = 64

const (
	defaultPool    = 4
	maxTopicLength = 256
)

// Request is what a caller asks a subscription to be.
type Request struct {
	Name           string
	Topic          string
	Filter         string
	Ref            domain.Ref
	Mode           string
	MaxConcurrency int
}

// build validates req and produces the record to store, enabled and stamped
// now. Errors are 400s, so misconfigured filters or bad refs are rejected
// before anything is stored, matching
// the acceptance criteria in issue #7: CS_VALIDATION_NAME for the name,
// CS_VALIDATION_FAILED for the rest.
func (s *Service) build(tenant, namespace string, req Request) (domain.Subscription, error) {
	name := strings.TrimSpace(req.Name)
	if err := domain.ValidateResourceName("subscription", name); err != nil {
		return domain.Subscription{}, err
	}
	topic := strings.TrimSpace(req.Topic)
	if err := validateTopic(topic); err != nil {
		return domain.Subscription{}, err
	}
	if err := validateRef(req.Ref); err != nil {
		return domain.Subscription{}, err
	}
	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		mode = domain.SubscriptionModeOrdered
	}
	if mode != domain.SubscriptionModeOrdered && mode != domain.SubscriptionModeUnordered {
		return domain.Subscription{}, invalid("invalid mode (must be ordered or unordered)")
	}
	if err := s.checkFilter(req.Filter); err != nil {
		return domain.Subscription{}, invalid(err.Error())
	}
	return domain.Subscription{
		Tenant:         tenant,
		Namespace:      namespace,
		Name:           name,
		Topic:          topic,
		Filter:         strings.TrimSpace(req.Filter),
		Ref:            req.Ref,
		Mode:           mode,
		MaxConcurrency: s.maxConcurrency(mode, req.MaxConcurrency),
		CreatedAtMS:    s.opts.Now().UnixMilli(),
		Enabled:        true,
	}, nil
}

// validateTopic refuses an empty or long topic, and one of the platform's
// own: a tenant does not read the installation's queues.
func validateTopic(topic string) error {
	if topic == "" || len(topic) > maxTopicLength {
		return invalid("invalid topic")
	}
	if domain.IsReservedTopic(topic) {
		return invalid(fmt.Sprintf("topics starting with %q are reserved for the platform", domain.ReservedTopicPrefix))
	}
	return nil
}

func validateRef(ref domain.Ref) error {
	if strings.TrimSpace(ref.Function) == "" {
		return invalid("ref.function is required")
	}
	if err := domain.ValidateAlias(ref.Alias); err != nil {
		return invalid(err.Error())
	}
	if ref.Version < 0 {
		return invalid("invalid ref.version")
	}
	return nil
}

// maxConcurrency is the number of messages in flight of a subscription in
// mode that asked for asked: one when ordered; the pool default when an
// unordered one asks for none, and at most MaxConcurrencyCap.
func (s *Service) maxConcurrency(mode string, asked int) int {
	if mode != domain.SubscriptionModeUnordered {
		return 1
	}
	if asked <= 0 {
		asked = s.opts.PoolDefault
	}
	return min(asked, MaxConcurrencyCap)
}

// invalid is the refusal of a request, 400 CS_VALIDATION_FAILED.
func invalid(message string) error {
	return cserrors.New(cserrors.CSValidationFailed, message)
}
