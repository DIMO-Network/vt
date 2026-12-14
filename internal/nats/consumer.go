package nats

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// ConsumerSpec describes a durable pull consumer bound to a stream.
type ConsumerSpec struct {
	Stream         string
	Durable        string
	FilterSubjects []string
	DeliverPolicy  jetstream.DeliverPolicy
	AckWait        time.Duration
	MaxDeliver     int
	MaxAckPending  int
	BackOff        []time.Duration
	Description    string
}

// maxBackOffStep caps the redelivery ladder's terminal rung. Matches the old
// DefaultBackOff's last step: past 10 minutes between attempts we're no longer
// buying meaningful drain time, just delaying the DLQ verdict.
const maxBackOffStep = 10 * time.Minute

// backOffLadder builds the redelivery ladder from the configured AckWait:
// [AckWait, 2*AckWait, 4*AckWait, ...] with each rung capped at maxBackOffStep
// but never below AckWait, so the ladder stays monotonic non-decreasing even
// when AckWait itself exceeds the cap.
//
// Deriving the ladder from AckWait (instead of a fixed table) is the scale
// review #1 fix: nats-server silently sets the consumer's effective ack
// deadline to BackOff[0] whenever a BackOff ladder is present
// (server/consumer.go, non-pedantic mode). The old fixed ladder started at 1s,
// which clamped the real ack deadline to 1 second regardless of ACK_WAIT —
// premature redelivery of in-flight messages under load, and early DLQ of
// genuinely slow ones.
func backOffLadder(ackWait time.Duration, steps int) []time.Duration {
	if steps <= 0 {
		return nil
	}
	ladder := make([]time.Duration, 0, steps)
	step := ackWait
	for i := 0; i < steps; i++ {
		ladder = append(ladder, step)
		// Double until the cap; when doubling would overshoot, climb to the
		// cap and stay there. If AckWait itself already exceeds the cap, hold
		// the current rung instead of dropping to it — the ladder must never
		// shrink below AckWait or the server-effective deadline shrinks too.
		switch next := step * 2; {
		case next <= maxBackOffStep:
			step = next
		case step < maxBackOffStep:
			step = maxBackOffStep
		}
	}
	return ladder
}

// consumerConfig normalizes a ConsumerSpec into the jetstream.ConsumerConfig
// EnsureConsumer submits. Split out so the AckWait/BackOff interaction is unit
// testable without a live JetStream.
//
// The returned bool reports whether an explicit caller-supplied BackOff[0]
// undercut AckWait and was raised to it — the caller should log a warning, as
// the configured ladder is not what will run. See backOffLadder for why
// BackOff[0] must never be below AckWait.
func consumerConfig(spec ConsumerSpec) (jetstream.ConsumerConfig, bool) {
	if spec.AckWait == 0 {
		spec.AckWait = 45 * time.Second
	}
	if spec.MaxDeliver == 0 {
		spec.MaxDeliver = 5
	}
	if spec.MaxAckPending == 0 {
		spec.MaxAckPending = 5000
	}
	raised := false
	if len(spec.BackOff) == 0 {
		// Default path: derive the ladder from AckWait so ACK_WAIT actually
		// governs the ack deadline (the server overrides it with BackOff[0]).
		spec.BackOff = backOffLadder(spec.AckWait, spec.MaxDeliver-1)
	} else if spec.BackOff[0] < spec.AckWait {
		// Explicit ladder that undercuts AckWait: the server would silently
		// shorten the ack deadline to BackOff[0]. Raise the first rung on a
		// COPY (specs may be shared/reused by callers) and flag it.
		raised = true
		fixed := make([]time.Duration, len(spec.BackOff))
		copy(fixed, spec.BackOff)
		fixed[0] = spec.AckWait
		spec.BackOff = fixed
	}
	// JetStream requires MaxDeliver > len(BackOff). Trim the ladder so a low
	// MaxDeliver configured via env doesn't crash startup.
	if len(spec.BackOff) >= spec.MaxDeliver {
		spec.BackOff = spec.BackOff[:spec.MaxDeliver-1]
	}

	return jetstream.ConsumerConfig{
		Durable:        spec.Durable,
		Name:           spec.Durable,
		DeliverPolicy:  spec.DeliverPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        spec.AckWait,
		MaxDeliver:     spec.MaxDeliver,
		MaxAckPending:  spec.MaxAckPending,
		BackOff:        spec.BackOff,
		FilterSubjects: spec.FilterSubjects,
		Description:    spec.Description,
	}, raised
}

// EnsureConsumer creates-or-updates a durable pull consumer for the given spec
// and returns the consumer handle. Callers must set DeliverPolicy explicitly —
// jetstream.DeliverAllPolicy is the zero value and we must not silently
// override it.
func (c *Client) EnsureConsumer(ctx context.Context, spec ConsumerSpec) (jetstream.Consumer, error) {
	cfg, raised := consumerConfig(spec)
	if raised {
		c.log.Warn().
			Str("consumer", spec.Durable).
			Dur("ack_wait", cfg.AckWait).
			Dur("configured_backoff_0", spec.BackOff[0]).
			Msg("consumer BackOff[0] undercuts AckWait; raised to AckWait (nats-server sets the ack deadline to BackOff[0])")
	}

	// DeliverPolicy (and its OptStart* companions) is immutable once a durable
	// exists: JetStream fixes it at creation. Passing a different value on a
	// subsequent boot (e.g. an operator flips NATS_DELIVER_POLICY new<->all)
	// makes CreateOrUpdateConsumer reject the update and crash startup. Reuse
	// the existing consumer's policy so re-provisioning is a no-op on that
	// field; the configured policy only takes effect on first creation.
	if existing, err := c.JS.Consumer(ctx, spec.Stream, spec.Durable); err == nil {
		ec := existing.CachedInfo().Config
		if ec.DeliverPolicy != cfg.DeliverPolicy {
			c.log.Warn().
				Str("consumer", spec.Durable).
				Str("configured", cfg.DeliverPolicy.String()).
				Str("existing", ec.DeliverPolicy.String()).
				Msg("nats consumer deliver policy is immutable; keeping existing policy")
		}
		cfg.DeliverPolicy = ec.DeliverPolicy
		cfg.OptStartSeq = ec.OptStartSeq
		cfg.OptStartTime = ec.OptStartTime
	}

	cons, err := c.JS.CreateOrUpdateConsumer(ctx, spec.Stream, cfg)
	if err != nil {
		return nil, fmt.Errorf("ensure consumer %s/%s: %w", spec.Stream, spec.Durable, err)
	}
	c.log.Info().Str("stream", spec.Stream).Str("consumer", spec.Durable).Int("filters", len(spec.FilterSubjects)).Msg("nats consumer ready")
	return cons, nil
}
