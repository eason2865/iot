package console

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"iot/internal/kafkaclient"

	"github.com/segmentio/kafka-go"
)

func (g *gateway) selectedLetter(w http.ResponseWriter, r *http.Request, ref letterRef) (recoveryRecord, bool) {
	if g.db == nil || g.letters == nil {
		http.Error(w, "单条重放需要控制台数据库和 Kafka", 503)
		return recoveryRecord{}, false
	}
	if ref.Partition < 0 || ref.Offset < 0 || len(ref.Digest) != 64 || len(ref.Cluster) > 128 {
		invalidTenantRequest(w)
		return recoveryRecord{}, false
	}
	ctx, cancel := context.WithTimeout(r.Context(), 9*time.Second)
	defer cancel()
	r = r.WithContext(ctx)
	s, ok := g.loadAlert(w, r)
	if !ok {
		return recoveryRecord{}, false
	}
	rec, err := g.letters.exact(r.Context(), s, r.PathValue("tenant"), ref)
	if errors.Is(err, errLetterMissing) {
		http.Error(w, "记录已过期、发生变化或不可重放", 409)
		return rec, false
	}
	if err != nil {
		http.Error(w, "无法核对死信记录", 503)
		return rec, false
	}
	return rec, true
}
func (g *gateway) previewReplay(w http.ResponseWriter, r *http.Request) {
	if !alertAccess(w, r) || !extendAgentDeadline(w) {
		return
	}
	if !current(r).Tenants[r.PathValue("tenant")].Write {
		http.Error(w, "没有此租户的写权限", 403)
		return
	}
	var ref letterRef
	if !decodeTenantRequest(w, r, &ref) {
		return
	}
	rec, ok := g.selectedLetter(w, r, ref)
	if !ok {
		return
	}
	a := newAlertAction(r, "replay")
	a.Device = rec.Device
	a.Record = &ref
	detail := fmt.Sprintf(localized(r, "%s · %s / 分区 %d / 偏移 %d。%s", "%s · %s / partition %d / offset %d. %s"), rec.Stage, g.letters.topic, ref.Partition, ref.Offset, rec.Impact)
	g.replyPreview(w, r, a, "replay", rec.Impact, detail)
}
func (g *gateway) confirmReplay(w http.ResponseWriter, r *http.Request, a alertAction) {
	if a.Record == nil {
		invalidTenantRequest(w)
		return
	}
	rec, ok := g.selectedLetter(w, r, *a.Record)
	if !ok {
		return
	}
	if rec.ack != nil && g.core == nil {
		http.Error(w, "命令服务不可用", 503)
		return
	}
	ref := rec.Ref
	ctx := r.Context()
	args := []any{ref.Cluster, g.letters.topic, ref.Partition, ref.Offset, ref.Digest, a.Actor, a.Tenant, a.Alert}
	result, err := g.db.ExecContext(ctx, `INSERT INTO console_dlq_replays(cluster_id,topic,partition_id,record_offset,digest,actor,tenant,event_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`, args...)
	if err != nil {
		http.Error(w, "无法保存重放记录", 503)
		return
	}
	n, err := result.RowsAffected()
	if err != nil {
		http.Error(w, "无法核对重放记录", 503)
		return
	}
	const where = " WHERE cluster_id=$1 AND topic=$2 AND partition_id=$3 AND record_offset=$4 AND digest=$5"
	if n == 0 {
		var completed bool
		if err := g.db.QueryRowContext(ctx, "SELECT completed_at IS NOT NULL FROM console_dlq_replays"+where, args[:5]...).Scan(&completed); err != nil {
			http.Error(w, "重放记录不一致", 409)
			return
		}
		replayOutcome(w, r, completed)
		return
	}
	// The browser may disconnect after the durable claim. Never automatically send
	// again after an ambiguous broker/RPC result or gateway crash.
	deadline := time.Now().Add(8 * time.Second)
	if parent, ok := ctx.Deadline(); ok && parent.Before(deadline) {
		deadline = parent
	}
	exec, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	if rec.ack != nil {
		_, err = g.core.AckCommand(exec, rec.ack)
	} else {
		writer := kafka.Writer{Transport: kafkaclient.Transport(), Addr: kafka.TCP(g.letters.brokers...), Topic: rec.topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, MaxAttempts: 1, BatchSize: 1, WriteTimeout: 5 * time.Second}
		err = writer.WriteMessages(exec, kafka.Message{Key: []byte(rec.key), Value: rec.value, Headers: []kafka.Header{{Key: "x-replayed-from-dlq", Value: []byte("true")}}})
		writer.Close()
	}
	if err == nil {
		_, err = g.db.ExecContext(exec, "UPDATE console_dlq_replays SET completed_at=clock_timestamp()"+where, args[:5]...)
	}
	replayOutcome(w, r, err == nil)
}
func replayOutcome(w http.ResponseWriter, r *http.Request, completed bool) {
	message := localized(r, "重放已登记，执行中或结果待核实。重复确认不会再次投递。", "Replay registered. Processing or awaiting verification. Confirming again will not resend.")
	if completed {
		message = localized(r, "单条重放已受理。请通过业务记录核对后续处理结果。", "Replay accepted. Verify the outcome in the business records.")
	}
	reply(w, map[string]any{"message": message, "completed": completed})
}
