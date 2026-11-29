package companion

import (
	"context"
	"database/sql"
	"errors"
)

const relationCatalogueThread = `SELECT thread_id FROM profile_index_topics
 WHERE owner_id=? AND upstream_id=? AND generation=? AND chat_id=? AND state='sent' AND thread_id>0 AND thread_id<>?
 GROUP BY thread_id HAVING COUNT(DISTINCT kind)=2`

func (s *Service) relationCatalogueArgs(expected Session) []any {
	return []any{s.Config.OwnerID, expected.UserID, expected.Generation, s.Config.BackupChatID, s.Config.BackupThreadID}
}

func (s *Service) claimRelationCatalogue(ctx context.Context, tx *sql.Tx, expected Session) (relationNoticePost, bool, error) {
	var post relationNoticePost
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='profile_index_topics')`).Scan(&exists); err != nil || !exists {
		return post, false, err
	}
	args := append(s.relationCatalogueArgs(expected), s.Config.OwnerID, expected.UserID, s.Config.BackupChatID, s.Archiver.now().UnixMilli())
	err := tx.QueryRowContext(ctx, `WITH catalogue AS (`+relationCatalogueThread+`)
 SELECT e.id,e.profile_id,e.kind,e.observed_at_ms,e.pushed_at_ms,t.thread_id,e.thread_id,e.message_id
 FROM relation_notice_catalogue c JOIN relation_notice_events e ON e.id=c.event_id
 JOIN mirror_topics p ON p.profile_id=e.profile_id AND p.thread_id=e.thread_id
 CROSS JOIN catalogue t
 WHERE e.owner_id=? AND e.upstream_id=? AND e.chat_id=? AND e.state='sent' AND e.message_id>0 AND t.thread_id<>e.thread_id
 AND c.state='pending' AND c.message_id=0 AND c.next_attempt_ms<=? AND c.thread_id IN (0,t.thread_id)
 ORDER BY e.observed_at_ms,e.id LIMIT 1`, args...).Scan(&post.ID, &post.Profile, &post.Kind, &post.Observed, &post.Pushed, &post.Thread, &post.ProfileThread, &post.ProfileMessage)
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
	args := append([]any{post.ID, post.Thread}, s.relationCatalogueArgs(expected)...)
	args = append(args, s.Config.OwnerID, expected.UserID, post.Profile, post.ProfileThread, post.ProfileMessage)
	result, err := tx.ExecContext(ctx, `UPDATE relation_notice_catalogue SET state='sending'
 WHERE event_id=? AND thread_id=? AND state IN ('preparing','sending') AND message_id=0
 AND thread_id IN (`+relationCatalogueThread+`)
 AND EXISTS(SELECT 1 FROM relation_notice_events e JOIN mirror_topics m ON m.profile_id=e.profile_id AND m.thread_id=e.thread_id
 WHERE e.id=event_id AND e.owner_id=? AND e.upstream_id=? AND e.profile_id=? AND e.thread_id=? AND e.message_id=? AND e.state='sent')`, args...)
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
