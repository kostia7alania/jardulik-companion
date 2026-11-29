package companion

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode"
)

func relationPushKind(message *Message) string {
	body := message.Text
	if body == "" {
		body = message.Caption
	}
	first, _, _ := strings.Cut(body, "\n")
	title := strings.TrimLeftFunc(first, func(r rune) bool { return !unicode.IsLetter(r) })
	switch strings.ToLower(strings.TrimRight(strings.TrimSpace(title), "!. ")) {
	case "у вас взаимная симпатия":
		return "mutual"
	case "вам поставили лайк":
		return "incoming"
	}
	return ""
}

func saveRelationPush(ctx context.Context, tx *sql.Tx, owner, upstream, profile int64, kind string, message *Message, now time.Time) error {
	pushed := time.Unix(message.Date, 0)
	if pushed.After(now) {
		return nil
	}
	// Enrich an unsent observation of the same event. A late push has its own receipt and time.
	result, err := tx.ExecContext(ctx, `UPDATE relation_notice_events SET
 pushed_at_ms=?,source_bot_id=?,source_message_id=?
 WHERE owner_id=? AND upstream_id=? AND profile_id=? AND kind=? AND state='pending'
 AND source_message_id=0 AND observed_at_ms BETWEEN ? AND ?
 AND NOT EXISTS(SELECT 1 FROM relation_notice_events
 WHERE owner_id=? AND upstream_id=? AND source_bot_id=? AND source_message_id=? AND kind=?)`,
		pushed.UnixMilli(), message.From.ID, message.ID, owner, upstream, profile, kind,
		pushed.Add(-2*relationNoticePollGap).UnixMilli(), pushed.Add(2*relationNoticePollGap).UnixMilli(),
		owner, upstream, message.From.ID, message.ID, kind)
	if err != nil {
		return err
	}
	matched, err := result.RowsAffected()
	if err != nil || matched > 0 {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO relation_notice_events(owner_id,upstream_id,profile_id,kind,observed_at_ms,pushed_at_ms,source_bot_id,source_message_id)
 VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING`, owner, upstream, profile, kind, now.UnixMilli(),
		pushed.UnixMilli(), message.From.ID, message.ID)
	return err
}

func (s *Store) saveRelationPushDeletion(ctx context.Context, update Update) error {
	deleted := update.DeletedBusinessMessages
	owner, source := s.cfg.OwnerID, s.cfg.SourceBotID
	if !s.cfg.RelationNoticesEnabled || owner <= 0 || source <= 0 || deleted.Chat.ID != source ||
		deleted.Chat.Type != "private" || !businessConnectionID(deleted.BusinessConnectionID) || len(deleted.MessageIDs) == 0 {
		return nil
	}
	if err := s.initBusinessContacts(ctx); err != nil {
		return err
	}
	if err := s.initRelationNoticeSchema(ctx); err != nil {
		return err
	}
	mu := s.SessionMutex(owner)
	mu.Lock()
	defer mu.Unlock()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "UPDATE meta SET value=value WHERE key='relation_notice_schema'"); err != nil {
		return err
	}
	var upstream int64
	var generation string
	err = tx.QueryRowContext(ctx, `SELECT upstream_id,session_generation FROM business_contact_connections
 WHERE id=? AND owner_id=? AND enabled=1 AND update_id<?`, deleted.BusinessConnectionID, owner, update.ID).Scan(&upstream, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	session, err := s.businessSession(ctx, tx, owner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if session.UserID != upstream || session.Generation != generation {
		return nil
	}
	now := time.Now().UnixMilli()
	for _, id := range deleted.MessageIDs {
		if _, err = tx.ExecContext(ctx, `INSERT INTO relation_notice_events(owner_id,upstream_id,profile_id,kind,observed_at_ms,pushed_at_ms,source_bot_id,source_message_id)
 SELECT owner_id,upstream_id,profile_id,kind||'_push_removed',?,pushed_at_ms,source_bot_id,source_message_id FROM relation_notice_events
 WHERE owner_id=? AND upstream_id=? AND source_bot_id=? AND source_message_id=? AND source_message_id>0
 AND kind IN ('incoming','mutual') AND pushed_at_ms>0 AND pushed_at_ms<=?
 ON CONFLICT DO NOTHING`, now, owner, upstream, source, id, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}
