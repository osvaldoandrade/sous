package poller

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// heartbeatTopic is the platform topic functions send the heartbeats of
// their activities to.
const heartbeatTopic = "cs.cadence.heartbeat"

// heartbeat is the body of a message on heartbeatTopic.
type heartbeat struct {
	ActivationID  string `json:"activation_id"`
	DetailsBase64 string `json:"details_base64"`
}

// decodeHeartbeat reads the body of a heartbeat. It reports false for one
// that cannot be read.
func decodeHeartbeat(body []byte) (heartbeat, bool) {
	var hb heartbeat
	err := json.Unmarshal(body, &hb)
	return hb, err == nil
}

// consumeHeartbeats passes the heartbeats of the activities in flight on to
// Cadence, at most cs_cadence_poller.heartbeat.max_per_second for each, until
// ctx ends.
func (p *poller) consumeHeartbeats(ctx context.Context) {
	_ = p.broker.ConsumePlatform(ctx, heartbeatTopic, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		return p.passHeartbeat(ctx, d)
	})
}

// passHeartbeat passes one heartbeat on to Cadence. A heartbeat that is of
// no use, because it cannot be read, its activity is not in flight here or
// one went out too recently, is answered all the same: retrying it would not
// make it useful.
func (p *poller) passHeartbeat(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
	hb, ok := decodeHeartbeat(d.Body)
	if !ok {
		return messaging.Outcome{}, nil
	}
	minGap := time.Second / time.Duration(max(1, p.cfg.CSCadencePoller.Heartbeat.MaxPerSecond))
	info, due := p.activities.heartbeat(hb.ActivationID, p.now(), minGap)
	if !due {
		return messaging.Outcome{}, nil
	}
	details, _ := base64.StdEncoding.DecodeString(hb.DetailsBase64)
	if err := p.client.RecordActivityHeartbeat(ctx, info.TaskToken, details); err != nil {
		return messaging.Outcome{}, cserrors.Wrap(cserrors.CSCadenceHBFailed, "failed to record cadence heartbeat", err)
	}
	return messaging.Outcome{}, nil
}
