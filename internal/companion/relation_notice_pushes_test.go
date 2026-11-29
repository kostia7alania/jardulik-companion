package companion

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestRelationNoticePushAndDeletionReachProfileAndCatalogue(t *testing.T) {
	ctx := context.Background()
	f := newRelationNoticeDeliveryFixture(t)
	s := f.s
	s.Store.cfg.SourceBotID = 4242
	s.Store.cfg.RelationNoticesEnabled = true
	f.add(t, 77, 24, "Саша", "")
	event := addRelationNoticeDeliveryEvent(t, f, 123, 5696, 77, "mutual")
	if err := s.Store.initReactionMessages(ctx); err != nil {
		t.Fatal(err)
	}
	pushed := f.now.Add(-time.Minute)
	liked := pushed.Add(-14 * time.Minute)
	if _, err := s.Store.DB.Exec(`INSERT INTO actions(id,owner_id,profile_id,kind,state) VALUES(1230,123,77,'Like','succeeded');
 INSERT INTO reaction_message_intents(action_id,owner_id,upstream_id,profile_id,generation,message,request_body,message_mode,policy_revision,template_index,attempted_at_ms)
 VALUES(1230,123,5696,77,'index-generation','привет',X'00','first',1,0,?);`, liked.UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Store.DB.Exec(`INSERT INTO profile_index_topics(owner_id,upstream_id,generation,kind,chat_id,thread_id,state)
 VALUES (123,5696,'index-generation','compatibility',-100123,700,'sent'),
        (123,5696,'index-generation','age',-100123,701,'sent')`); err != nil {
		t.Fatal(err)
	}
	topic := profileIndexTopic{Owner: 123, Upstream: 5696, Chat: -100123, Thread: 700}
	if err := writeCatalogueTitle(ctx, s.Store.DB, topic, catalogueTitleState{State: "sent"}); err != nil {
		t.Fatal(err)
	}
	connection := mutateBusinessUpdate(t, businessTestConnection(t, 123, 100, true), func(body map[string]any) {
		body["business_connection"].(map[string]any)["date"] = liked.Add(-time.Hour).Unix()
	})
	businessTestIngest(t, s.Store, connection)
	push := mutateBusinessUpdate(t, businessTestMessage(t, 4242, 123, 101, ""), func(body map[string]any) {
		message := body["business_message"].(map[string]any)
		message["caption"] = "💘 У вас взаимная симпатия!\nСаша, 24"
		message["date"] = pushed.Unix()
	})
	businessTestIngest(t, s.Store, push)
	businessTestIngest(t, s.Store, push)

	var count, pushID, pushedMS int64
	if err := s.Store.DB.QueryRow(`SELECT COUNT(*),MAX(id),MAX(pushed_at_ms) FROM relation_notice_events`).Scan(&count, &pushID, &pushedMS); err != nil || count != 1 || pushID != event || pushedMS != pushed.UnixMilli() {
		t.Fatalf("push must enrich pending observation exactly once: count=%d id=%d pushed=%d error=%v", count, pushID, pushedMS, err)
	}
	for _, source := range []int64{1111, 4242, 4242} {
		businessTestIngest(t, s.Store, businessTestUpdate(t, map[string]any{
			"update_id": int64(102), "deleted_business_messages": map[string]any{
				"business_connection_id": "fixture-connection-123",
				"chat":                   map[string]any{"id": source, "type": "private"},
				"message_ids":            []int64{900, 999},
			},
		}))
	}
	if err := s.Store.DB.QueryRow(`SELECT COUNT(*) FROM relation_notice_events WHERE kind='mutual_push_removed' AND source_bot_id=4242 AND source_message_id=900`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("deletion must match a known push once: count=%d error=%v", count, err)
	}

	for i, want := range []struct {
		text   string
		thread int64
	}{
		{"🔔 Пуш через 14 мин после нашего лайка", 177},
		{"Пуш о взаимности исчез", 177},
		{"💘 Саша · пуш через 14 мин", 700},
		{"🫥 Саша · пуш исчез", 700},
	} {
		if worked, err := s.deliverRelationNotice(ctx); err != nil || !worked {
			t.Fatalf("delivery %d failed: %v, %v", i, worked, err)
		}
		var body string
		var thread int64
		var entities []MessageEntity
		if err := json.Unmarshal(f.bodies[i]["text"], &body); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(f.bodies[i]["message_thread_id"], &thread); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(f.bodies[i]["entities"], &entities); err != nil {
			t.Fatal(err)
		}
		if thread != want.thread || !strings.Contains(body, want.text) || validMessageEntities(body, entities) != nil {
			t.Fatalf("post %d came out as %d %q", i, thread, body)
		}
		if i == 2 && (len(entities) != 1 || entities[0].URL != "https://t.me/c/123/177/2001") {
			t.Fatalf("catalogue link points outside the notice: %#v", entities)
		}
	}
	if worked, err := s.deliverRelationNotice(ctx); err != nil || worked {
		t.Fatalf("unexpected repeat: %v, %v", worked, err)
	}
}

func TestRelationNoticeMigrationRetainsPublishedReceipt(t *testing.T) {
	f := newProfileIndexesFixture(t)
	ctx := context.Background()
	if _, err := f.s.Store.DB.Exec(`CREATE TABLE relation_notice_events (
 id INTEGER PRIMARY KEY, owner_id INTEGER NOT NULL, upstream_id INTEGER NOT NULL, profile_id INTEGER NOT NULL,
 kind TEXT NOT NULL, observed_at_ms INTEGER NOT NULL, state TEXT NOT NULL,
 chat_id INTEGER NOT NULL, thread_id INTEGER NOT NULL, message_id INTEGER NOT NULL, next_attempt_ms INTEGER NOT NULL, error TEXT NOT NULL,
 UNIQUE(owner_id,upstream_id,profile_id,kind));
 CREATE INDEX relation_notice_events_due ON relation_notice_events(state,next_attempt_ms,id);
 INSERT INTO relation_notice_events VALUES (9,123,5696,77,'mutual',1794050000000,'sent',-100123,177,1515,0,'');`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.s.initRelationNotices(ctx); err != nil {
			t.Fatal(err)
		}
	}
	state, chat, thread, message := readRelationNoticeDeliveryReceipt(t, f, 9)
	if state != "sent" || chat != -100123 || thread != 177 || message != 1515 {
		t.Fatalf("legacy receipt changed: %s %d %d %d", state, chat, thread, message)
	}
	if worked, err := f.s.deliverRelationNotice(ctx); err != nil || worked {
		t.Fatalf("legacy receipt replayed: %v, %v", worked, err)
	}
}
