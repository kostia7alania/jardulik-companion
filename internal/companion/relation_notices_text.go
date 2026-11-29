package companion

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

func (p relationNoticePost) pushRemoved() bool {
	return strings.HasSuffix(p.Kind, "_push_removed")
}

func (s *Service) relationNoticeText(ctx context.Context, post relationNoticePost, upstream int64, link string) (string, []MessageEntity, error) {
	icon, heading := "❤️", "Вам поставили лайк"
	switch post.Kind {
	case "mutual":
		icon, heading = "💘", "У вас взаимная симпатия!"
	case "incoming_push_removed":
		icon, heading = "🫥", "Пуш о лайке исчез"
	case "mutual_push_removed":
		icon, heading = "🫥", "Пуш о взаимности исчез"
	}
	at := post.Observed
	detail, short := "", ""
	switch {
	case post.pushRemoved():
		detail = "Замечено через " + relationNoticeDelay(post.Observed-post.Pushed) + " после пуша"
		short = "пуш исчез через " + relationNoticeDelay(post.Observed-post.Pushed)
	case post.Pushed > 0:
		at = post.Pushed
		detail, short = "🔔 Пуш Jardulik", "пуш Jardulik"
	}
	if post.Kind == "mutual" {
		delay, err := s.relationNoticeLikeDelay(ctx, upstream, post.Profile, at)
		if err != nil {
			return "", nil, err
		}
		if delay != "" {
			detail, short = "🔎 Замечено через "+delay+" после нашего лайка", "замечено через "+delay
			if post.Pushed > 0 {
				detail, short = "🔔 Пуш через "+delay+" после нашего лайка", "пуш через "+delay
			}
		}
	}
	timestamp := time.UnixMilli(at).UTC()
	if post.ProfileThread > 0 {
		profile, err := s.Store.Profile(ctx, s.Config.OwnerID, post.Profile)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", nil, err
		}
		name := profileIndexName(profile.Profile, post.Profile)
		if short == "" {
			short = timestamp.In(time.FixedZone("UTC+3", 3*60*60)).Format("2.01, 15:04")
		}
		prefix := icon + " "
		return prefix + name + " · " + short, []MessageEntity{
			{Type: "text_link", Offset: textUnits(prefix), Length: textUnits(name), URL: link},
		}, nil
	}

	header := icon + " " + heading
	prefix := header + "\n" + displayTime(timestamp.Format(time.RFC3339)) + "\n"
	if detail != "" {
		prefix += detail + "\n"
	}
	const label = "Анкета"
	return prefix + label, []MessageEntity{
		{Type: "bold", Length: textUnits(header)},
		{Type: "text_link", Offset: textUnits(prefix), Length: textUnits(label), URL: link},
	}, nil
}

func (s *Service) relationNoticeLikeDelay(ctx context.Context, upstream, profile, until int64) (string, error) {
	exists, err := snapshotHasTable(ctx, s.Store.DB, "reaction_message_intents")
	if err != nil || !exists {
		return "", err
	}
	var sent int64
	err = s.Store.DB.QueryRowContext(ctx, `SELECT COALESCE(MAX(i.attempted_at_ms),0)
 FROM reaction_message_intents i JOIN actions a ON a.id=i.action_id AND a.owner_id=i.owner_id AND a.profile_id=i.profile_id
 WHERE i.owner_id=? AND i.upstream_id=? AND i.profile_id=? AND i.attempted_at_ms>0
 AND i.attempted_at_ms/1000<=?/1000 AND a.kind='Like' AND a.state='succeeded'`, s.Config.OwnerID, upstream, profile, until).Scan(&sent)
	if err != nil || sent == 0 {
		return "", err
	}
	return relationNoticeDelay(until - sent), nil
}

func relationNoticeDelay(milliseconds int64) string {
	if milliseconds < time.Minute.Milliseconds() {
		return "меньше минуты"
	}
	minutes := (milliseconds + 30_000) / 60_000
	switch {
	case minutes < 60:
		return fmt.Sprintf("%d мин", minutes)
	case minutes%60 == 0:
		return fmt.Sprintf("%d ч", minutes/60)
	default:
		return fmt.Sprintf("%d ч %d мин", minutes/60, minutes%60)
	}
}
