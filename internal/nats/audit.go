package nats

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
)

// PublishTriggerFiredAsync writes a per-fire audit record to the audit stream
// keyed on developer license and returns the ack future. Async publish keeps
// a stalled audit stream from backpressuring the evaluation path (the
// in-flight ceiling is NATS_PUBLISH_ASYNC_MAX_PENDING); returning the future
// lets the audit queue's drainer await server-side persistence, so billing
// counts acks rather than enqueues (scale review #7 - a persist failure on a
// discarded future was silent loss counted as success).
//
// Lives in audit.go (was bridge.go) since the Kafka->NATS republish helpers
// were ripped out post-cutover. The audit stream is the only publish path
// the service owns now; everything else is a consume + dispatch.
func (c *Client) PublishTriggerFiredAsync(_ context.Context, owner string, record []byte) (jetstream.PubAckFuture, error) {
	subject := AuditSubject(owner)
	future, err := c.JS.PublishAsync(subject, record)
	if err != nil {
		MetricsPublish(c.cfg.AuditStream, "error")
		return nil, fmt.Errorf("audit publish %q: %w", subject, err)
	}
	MetricsPublish(c.cfg.AuditStream, "ok")
	return future, nil
}

// PublishTriggerFired is the fire-and-forget adapter kept for sync-mode /
// test wiring of webhookdispatcher.AuditPublisher. It discards the ack
// future - a server-side NACK surfaces only through the client's async error
// handler (logged + counted as async_error). Production audit publishing
// goes through auditqueue, which awaits the future.
func (c *Client) PublishTriggerFired(ctx context.Context, owner string, record []byte) error {
	_, err := c.PublishTriggerFiredAsync(ctx, owner, record)
	return err
}
