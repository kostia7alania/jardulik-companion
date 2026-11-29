package companion

import (
	"context"
	"database/sql"
	"errors"
)

func (s *Service) claimRelationCatalogue(ctx context.Context, tx *sql.Tx, expected Session) (relationNoticePost, bool, error) {
	var post relationNoticePost
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='profile_index_topics')`).Scan(&exists); err != nil || !exists {
		return post, false, err
	}
	topic, err := confirmedCatalogueTopic(ctx, tx, s.Config.OwnerID, expected.UserID, s.Config.BackupChatID, expected.Generation)
	if err != nil || topic.Thread == 0 || topic.Thread == s.Config.BackupThreadID {
		return post, false, err
	}
	post.Thread = topic.Thread
	err = tx.QueryRowContext(ctx, `SELECT e.id,e.profile_id,e.kind,e.observed_at_ms,e.pushed_at_ms,e.thread_id,e.message_id
 FROM relation_notice_catalogue c JOIN relation_notice_events e ON e.id=c.event_id
 JOIN mirror_topics p ON p.profile_id=e.profile_id AND p.thread_id=e.thread_id
 WHERE e.owner_id=? AND e.upstream_id=? AND e.chat_id=? AND e.state='sent' AND e.message_id>0 AND e.thread_id<>?
 AND c.state='pending' AND c.message_id=0 AND c.next_attempt_ms<=? AND c.thread_id IN (0,?)
 ORDER BY e.observed_at_ms,e.id LIMIT 1`,
		s.Config.OwnerID, expected.UserID, s.Config.BackupChatID, topic.Thread, s.Archiver.now().UnixMilli(), topic.Thread).
		Scan(&post.ID, &post.Profile, &post.Kind, &post.Observed, &post.Pushed, &post.ProfileThread, &post.ProfileMessage)
	if errors.Is(err, sql.ErrNoRows) {
		return post, false, nil
	}
	if err != nil {
		return post, false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE relation_notice_catalogue SET state='preparing',thread_id=?,error='' WHERE event_id=? AND state='pending'`, post.Thread, post.ID); err != nil {
		return post, false, err
	}
	err = tx.Commit()
	return post, err == nil, err
}

func (s *Service) markRelationCatalogueSending(ctx context.Context, tx *sql.Tx, post relationNoticePost, expected Session) (string, int64, error) {
	link := profileIndexCardURL(s.Config.BackupChatID, post.ProfileThread, post.ProfileMessage)
	if link == "" {
		return "", 0, errOpeningPostSource
	}
	topic, err := confirmedCatalogueTopic(ctx, tx, s.Config.OwnerID, expected.UserID, s.Config.BackupChatID, expected.Generation)
	if err != nil {
		return "", 0, err
	}
	if topic.Thread != post.Thread {
		return "", 0, errOpeningPostSource
	}
	result, err := tx.ExecContext(ctx, `UPDATE relation_notice_catalogue SET state='sending'
 WHERE event_id=? AND thread_id=? AND state IN ('preparing','sending') AND message_id=0
 AND EXISTS(SELECT 1 FROM relation_notice_events e JOIN mirror_topics m ON m.profile_id=e.profile_id AND m.thread_id=e.thread_id
 WHERE e.id=event_id AND e.owner_id=? AND e.upstream_id=? AND e.profile_id=? AND e.chat_id=? AND e.thread_id=? AND e.message_id=? AND e.state='sent')`,
		post.ID, post.Thread, s.Config.OwnerID, expected.UserID, post.Profile, s.Config.BackupChatID, post.ProfileThread, post.ProfileMessage)
	if err != nil {
		return "", 0, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return "", 0, err
	}
	if n != 1 {
		return "", 0, errOpeningPostSource
	}
	return link, 0, tx.Commit()
}

func (s *Service) finishRelationCatalogue(ctx context.Context, post relationNoticePost, message int64, state string, next int64, detail string) error {
	result, err := s.Store.DB.ExecContext(ctx, `UPDATE relation_notice_catalogue
 SET state=?,message_id=?,next_attempt_ms=?,error=?
 WHERE event_id=? AND thread_id=? AND message_id=0 AND state IN ('preparing','sending')`,
		state, message, next, detail, post.ID, post.Thread)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return errors.New("relation catalogue receipt not committed")
	}
	return err
}
