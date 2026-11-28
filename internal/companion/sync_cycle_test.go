package companion

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func syncFixture(t *testing.T) (*Service, *time.Time) {
	t.Helper()
	cfg := testConfig(t)
	cfg.SyncCycleEnabled = true
	s, err := NewService(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	now := time.Now().UTC().Truncate(time.Millisecond)
	s.Client.Now = func() time.Time { return now }
	s.Crawler.now = func() time.Time { return now }
	s.Watcher.now = func() time.Time { return now }
	s.Client.HTTP.Transport = handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatalf("unexpected source HTTP %s %s", r.Method, r.URL.Path)
	})}
	ctx := context.Background()
	if err = s.Store.User(ctx, 1, "sync test"); err != nil {
		t.Fatal(err)
	}
	if err = s.Store.SaveSession(ctx, 1, Session{Token: "test", Refresh: "refresh", UserID: 101, Generation: "source-one", Expires: now.Add(time.Hour).Unix()}); err != nil {
		t.Fatal(err)
	}
	if err = s.Store.InitSyncCycles(ctx); err != nil {
		t.Fatal(err)
	}
	return s, &now
}

func syncStatus(t *testing.T, s *Service) SyncCycle {
	t.Helper()
	c, err := s.Store.SyncCycle(context.Background(), 1)
	if err != nil || c == nil {
		t.Fatalf("cycle=%v error=%v", c, err)
	}
	return *c
}

func TestSyncCycleAdoptsBroadRunAndRestartPreservesCursor(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	j, err := s.Crawler.Request(ctx, 1, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("UPDATE feed_crawls SET mode=3,page=69,hydrated=68 WHERE owner_id=1"); err != nil {
		t.Fatal(err)
	}
	before, err := s.Store.CrawlStatus(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	started, err := s.startSyncCycle(ctx, 1, *now)
	if err != nil || !started {
		t.Fatalf("start=%v err=%v", started, err)
	}
	c := syncStatus(t, s)
	if c.SearchRunID != j.RunID || c.StartedAt != j.StartedAt || c.Stage != "search" {
		t.Fatalf("bad adoption %+v", c)
	}
	restarted, err := NewService(s.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	restarted.Client.Now = func() time.Time { return *now }
	restarted.Crawler.now = func() time.Time { return *now }
	if started, err = restarted.startSyncCycle(ctx, 1, now.Add(48*time.Hour)); err != nil || started {
		t.Fatalf("restart duplicated cycle: %v %v", started, err)
	}
	after, err := s.Store.CrawlStatus(ctx, 1)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("cursor changed: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestSyncCycleStartsNextCollectionWhilePublicationIsBusy(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if started, err := s.startSyncCycle(ctx, 1, *now); err != nil || !started {
		t.Fatalf("initial collection: started=%t err=%v", started, err)
	}
	first := syncStatus(t, s)
	ids := syncFinishSearch(t, s, first, *now, Profile{"userId": 7, "age": 30})
	if _, err := s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	collected := syncStatus(t, s)
	if collected.Stage != "draining" || collected.CollectedAt != now.UnixMilli() ||
		collected.CollectedVersionID != ids[0] || collected.CollectedPresenceEventID != 0 {
		t.Fatalf("source cutoff not committed: %+v", collected)
	}
	if started, err := s.startSyncCycle(ctx, 1, time.UnixMilli(first.NextCycle-1)); err != nil || started {
		t.Fatalf("started too early: started=%t err=%v", started, err)
	}
	held, locked, err := s.Store.trySyncPublicationLock()
	if err != nil || !locked {
		t.Fatalf("publication lock: locked=%t err=%v", locked, err)
	}
	defer held()
	*now = time.UnixMilli(first.NextCycle)
	if started, err := s.startSyncCycle(ctx, 1, *now); err != nil || !started {
		t.Fatalf("due collection waited for publication: started=%t err=%v", started, err)
	}
	second := syncStatus(t, s)
	if second.ID == first.ID || second.SearchRunID == first.SearchRunID || second.Stage != "search" || second.CollectedAt != 0 {
		t.Fatalf("next source cycle not isolated: %+v", second)
	}
	if _, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30, "name": "next version"}}, "fixture"); err != nil {
		t.Fatal(err)
	}
	prior, err := scanSyncCycle(s.Store.DB.QueryRow("SELECT "+syncCycleColumns+" FROM sync_cycles WHERE id=?", first.ID))
	if err != nil || prior == nil || !reflect.DeepEqual(*prior, collected) {
		t.Fatalf("older cycle changed: %+v err=%v", prior, err)
	}
	if started, err := s.startSyncCycle(ctx, 1, now.Add(48*time.Hour)); err != nil || started {
		t.Fatalf("duplicate active source cycle: started=%t err=%v", started, err)
	}
}

func TestSyncCycleCollectionMigrationKeepsBlockedSourcesAndBackfillsCutoffs(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	db := s.Store.DB
	if _, err := db.Exec(`DROP INDEX sync_cycle_active_owner;
 ALTER TABLE sync_cycles DROP COLUMN collected_at_ms;
 ALTER TABLE sync_cycles DROP COLUMN collected_version_id;
 ALTER TABLE sync_cycles DROP COLUMN collected_presence_event_id;
 CREATE UNIQUE INDEX sync_cycle_active_owner ON sync_cycles(owner_id) WHERE stage NOT IN ('complete','superseded');`); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.User(ctx, 2, "other fixture"); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.SaveSession(ctx, 2, Session{Token: "test", Refresh: "test", UserID: 102, Generation: "new-source-two"}); err != nil {
		t.Fatal(err)
	}
	ids, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30}}, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	at := now.UnixMilli()
	if _, err = db.Exec(`INSERT INTO sync_cycles(id,owner_id,upstream_id,generation,stage,search_run_id,started_at_ms,updated_at_ms,next_cycle_ms)
 VALUES('prepared',1,101,'source-one','draining','first',?,?,?),
 ('blocked',2,102,'source-two','blocked','second',?,?,?)`,
		at, at, at, at, at, at); err != nil {
		t.Fatal(err)
	}
	if c := syncStatus(t, s); c.ID != "prepared" || c.CollectedAt != 0 {
		t.Fatalf("read-only legacy status failed: %+v", c)
	}
	for i := 0; i < 2; i++ {
		if err = s.Store.InitSyncCycles(ctx); err != nil {
			t.Fatal(err)
		}
	}
	prepared := syncStatus(t, s)
	if prepared.Stage != "draining" || prepared.CollectedAt != at || prepared.CollectedVersionID != ids[0] {
		t.Fatalf("prepared collection migration: %+v", prepared)
	}
	blocked, err := s.Store.SyncCycle(ctx, 2)
	if err != nil || blocked == nil || blocked.CollectedAt != 0 || blocked.Stage != "blocked" {
		t.Fatalf("blocked source migration: %+v err=%v", blocked, err)
	}
	if started, err := s.startSyncCycle(ctx, 2, now.Add(48*time.Hour)); err != nil || started {
		t.Fatalf("legacy blocked source restarted: started=%t err=%v", started, err)
	}
}

func TestSyncCycleHardPauseAndSourceSwitchNeverRestart(t *testing.T) {
	for _, kind := range []string{"hard_pause", "user_pause", "generation", "upstream"} {
		t.Run(kind, func(t *testing.T) {
			s, now := syncFixture(t)
			ctx := context.Background()
			if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
				t.Fatal(err)
			}
			before := syncStatus(t, s)
			switch kind {
			case "hard_pause":
				if err := s.Store.SetMeta(ctx, dailyCrawlBlockKey(1), "1"); err != nil {
					t.Fatal(err)
				}
			case "user_pause":
				s.Store.Pause(ctx, 1, true)
			default:
				ss, err := s.Store.Session(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				if kind == "generation" {
					ss.Generation = "new-generation"
				} else {
					ss.UserID = 202
				}
				if err = s.Store.SaveSession(ctx, 1, ss); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.SyncCycleStep(ctx); err != nil {
				t.Fatal(err)
			}
			c := syncStatus(t, s)
			if c.ID != before.ID || c.Stage != "blocked" || c.SearchRunID != before.SearchRunID {
				t.Fatalf("unsafe lifecycle %+v", c)
			}
			if started, err := s.startSyncCycle(ctx, 1, now.Add(72*time.Hour)); err != nil || started {
				t.Fatalf("blocked restarted %v %v", started, err)
			}
			if kind == "hard_pause" {
				v := s.Store.Meta(ctx, dailyCrawlBlockKey(1))
				if v != "1" {
					t.Fatal("hard pause cleared")
				}
			}
		})
	}
}

func syncFinishSearch(t *testing.T, s *Service, c SyncCycle, now time.Time, profiles ...Profile) []int64 {
	t.Helper()
	ctx := context.Background()
	ids, err := s.Store.ArchiveViewed(ctx, 1, profiles, "GET /user/getUser (crawl catalog)")
	if err != nil {
		t.Fatal(err)
	}
	raw := `[{"userId":1,"totalCount":1}]`
	result, err := s.Store.DB.Exec(`INSERT INTO location_batches(owner_id,run_id,upstream_id,generation,country,city,source_page,page_size,total_count,raw_json,source_sha,captured_at) VALUES(?,?,101,'source-one','','',1,20,?,?,'test',?)`, 1, c.SearchRunID, len(profiles), raw, now.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	batch, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	for i, p := range profiles {
		if _, err = s.Store.DB.Exec("INSERT INTO crawl_location_results(owner_id,run_id,profile_id,first_batch_id,state,version_id,completed_at) VALUES(?,?,?,?,?,?,?)", 1, c.SearchRunID, p.ID(), batch, "hydrated", ids[i], now.UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.Store.DB.Exec("UPDATE feed_crawls SET state='done',reason='empty_page',mode=3 WHERE owner_id=1"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("UPDATE crawl_presence_runs SET finished_at=? WHERE owner_id=1 AND run_id=?", now.Format(time.RFC3339Nano), c.SearchRunID); err != nil {
		t.Fatal(err)
	}
	return ids
}

func TestSyncCycleFiniteRefreshReusesAcceptedFullHydrations(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	ids := syncFinishSearch(t, s, c, *now, Profile{"userId": 7, "age": 30}, Profile{"userId": 8, "age": 40})
	if _, err := s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	if syncStatus(t, s).Stage != "refresh" {
		t.Fatal("did not enter refresh")
	}
	// A discovery arriving after snapshot is not allowed to extend the finite sweep.
	if _, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 9, "age": 20}}, "fixture"); err != nil {
		t.Fatal(err)
	}
	// A repeated seed after a committed stage transition must not enlarge membership.
	if err := s.Store.seedSyncRefresh(ctx, c, *now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	if syncStatus(t, s).Stage != "draining" {
		t.Fatal("repeated full GETs or extended cohort")
	}
	var count int
	if err := s.Store.DB.QueryRow("SELECT COUNT(*) FROM sync_refresh_items WHERE cycle_id=? AND state='available'", c.ID).Scan(&count); err != nil || count != 2 {
		t.Fatalf("cohort count %d %v", count, err)
	}
	var version int64
	if err := s.Store.DB.QueryRow("SELECT version_id FROM sync_refresh_items WHERE cycle_id=? AND profile_id=7", c.ID).Scan(&version); err != nil || version != ids[0] {
		t.Fatal("hydration version not pinned")
	}
}

func TestSyncCycleCollectionContinuesWhenCompatibilityPlanningFails(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	s.Config.CompatibilityEnabled = true
	if err := s.Store.SaveAccount(ctx, 1, Profile{"userId": 101, "age": 30, "freezeState": false}); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.InitCompatibility(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Store.DB.Exec(`CREATE TRIGGER fail_compatibility_plan BEFORE INSERT ON compatibility_cycle_scans
 BEGIN SELECT RAISE(ABORT,'fixture compatibility planner unavailable'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	cycle := syncStatus(t, s)
	if _, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30}}, "fixture"); err != nil {
		t.Fatal(err)
	}
	syncFinishSearch(t, s, cycle, *now)
	if worked, err := s.SyncCycleStep(ctx); err != nil || !worked || syncStatus(t, s).Stage != "refresh" {
		t.Fatalf("source search did not checkpoint: worked=%t err=%v", worked, err)
	}

	calls := 0
	s.Client.HTTP.Transport = handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/user/getUser" || r.URL.Query().Get("targetUserId") != "7" {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		calls++
		_ = json.NewEncoder(w).Encode(Profile{"userId": 7, "age": 30, "name": "updated"})
	})}
	if worked, err := s.SyncCycleStep(ctx); err != nil || !worked || calls != 1 {
		t.Fatalf("source refresh did not run: worked=%t calls=%d err=%v", worked, calls, err)
	}
	var state string
	if err := s.Store.DB.QueryRow(`SELECT state FROM sync_refresh_items WHERE cycle_id=? AND profile_id=7`, cycle.ID).Scan(&state); err != nil || state != "available" {
		t.Fatalf("source refresh not saved: state=%s err=%v", state, err)
	}
	if worked, err := s.SyncCycleStep(ctx); err != nil || !worked || syncStatus(t, s).Stage != "draining" {
		t.Fatalf("source refresh did not finish: worked=%t err=%v", worked, err)
	}
	if worked, err := s.SyncCycleStep(ctx); err == nil || worked || syncStatus(t, s).Stage != "draining" || calls != 1 {
		t.Fatalf("final compatibility gate bypassed: worked=%t calls=%d err=%v", worked, calls, err)
	}
}

func TestSyncCycleSearchCompletionMustBeProven(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	if _, err := s.Store.DB.Exec("UPDATE feed_crawls SET state='done',reason='empty_page',mode=3 WHERE owner_id=1"); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.seedSyncRefresh(ctx, c, *now); err == nil {
		t.Fatal("unproven finished presence ledger accepted")
	}
	if syncStatus(t, s).Stage != "search" {
		t.Fatal("advanced partial source branch")
	}
}

func TestSyncCycleFreshReceiptBindingAndRefreshBudget(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	ids, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30}, {"userId": 8, "age": 30}}, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []int64{7, 8} {
		if _, err = s.Store.DB.Exec("INSERT INTO sync_refresh_items(cycle_id,profile_id,version_id) VALUES(?,?,?)", c.ID, id, ids[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.Store.DB.Exec("UPDATE sync_cycles SET stage='refresh' WHERE id=?", c.ID); err != nil {
		t.Fatal(err)
	}
	c.Stage = "refresh"
	ss, err := s.Store.Session(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Store.RecordSyncFullCapture(ctx, 1, ss, 7, ids[0], now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	wrong := ss
	wrong.Generation = "foreign"
	if err = s.Store.RecordSyncFullCapture(ctx, 1, wrong, 8, ids[1], now.Add(time.Second)); err == nil {
		t.Fatal("foreign source receipt accepted")
	}
	if err = s.Store.reuseSyncRefresh(ctx, c); err != nil {
		t.Fatal(err)
	}
	target, err := s.claimSyncRefresh(ctx, c, *now)
	if err != nil || target != 8 {
		t.Fatalf("target=%d err=%v", target, err)
	}
	if target, err = s.claimSyncRefresh(ctx, c, *now); err != nil || target != 0 {
		t.Fatalf("gap bypass target=%d err=%v", target, err)
	}
	if _, err = s.Store.DB.Exec("UPDATE profile_watch_budget SET used=?,next_request=0", s.Watcher.Config.WatchDailyLimit); err != nil {
		t.Fatal(err)
	}
	if target, err = s.claimSyncRefresh(ctx, c, now.Add(time.Minute)); err != nil || target != 0 {
		t.Fatalf("cap bypass target=%d err=%v", target, err)
	}
}

func TestSyncCycleRefreshConfirmedMissingDoesNotFetchOrDeleteArchive(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	ids, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30}}, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("INSERT INTO sync_refresh_items(cycle_id,profile_id,version_id) VALUES(?,?,?)", c.ID, 7, ids[0]); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("UPDATE sync_cycles SET stage='refresh' WHERE id=?", c.ID); err != nil {
		t.Fatal(err)
	}
	c.Stage = "refresh"
	if _, err = s.Store.recordProfilePresence(ctx, 1, 7, false, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	// An old unavailable state alone must not be mistaken for a fresh bound GET.
	calls := 0
	s.Client.HTTP.Transport = handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.WriteHeader(http.StatusNoContent) })}
	ss, _ := s.Store.Session(ctx, 1)
	if _, err = s.syncRefreshOne(ctx, c, ss, *now); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("confirmed missing GET calls=%d", calls)
	}
	var state string
	if err = s.Store.DB.QueryRow("SELECT state FROM sync_refresh_items WHERE cycle_id=? AND profile_id=7", c.ID).Scan(&state); err != nil || state != "unavailable" {
		t.Fatalf("state %s error %v", state, err)
	}
	if _, err = s.Store.Version(ctx, 1, ids[0]); err != nil {
		t.Fatal("archive lost", err)
	}
}

func TestSyncCycleRefreshMakesOnlyOneBoundedGETAndCheckpoints(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	ids, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30}}, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("INSERT INTO sync_refresh_items(cycle_id,profile_id,version_id) VALUES(?,?,?)", c.ID, 7, ids[0]); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("UPDATE sync_cycles SET stage='refresh' WHERE id=?", c.ID); err != nil {
		t.Fatal(err)
	}
	calls := 0
	s.Client.HTTP.Transport = handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.Path != "/user/getUser" || r.URL.Query().Get("viewerUserId") != "101" || r.URL.Query().Get("targetUserId") != "7" {
			t.Error("wrong refresh request")
		}
		_ = json.NewEncoder(w).Encode(Profile{"userId": 7, "age": 30, "name": "updated"})
	})}
	if _, err = s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || syncStatus(t, s).Stage != "draining" {
		t.Fatalf("calls=%d cycle=%+v", calls, syncStatus(t, s))
	}
}

func TestSyncCyclePublicationGateFailsClosedWithoutCycle(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if allowed, err := s.Store.SyncPublicationAllowed(ctx, 1); err != nil || allowed {
		t.Fatalf("startup barrier=%v %v", allowed, err)
	}
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	for _, stage := range []string{"search", "refresh", "draining", "blocked", "publishing", "complete"} {
		if _, err := s.Store.DB.Exec("UPDATE sync_cycles SET stage=? WHERE id=?", stage, c.ID); err != nil {
			t.Fatal(err)
		}
		allowed, err := s.Store.SyncPublicationAllowed(ctx, 1)
		if err != nil || allowed != (stage == "publishing" || stage == "complete") {
			t.Fatalf("stage %s allowed %v %v", stage, allowed, err)
		}
	}
	if _, err := s.startSyncCycle(ctx, 1, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if syncStatus(t, s).ID != c.ID {
		t.Fatal("cycle overlapped before daily due")
	}
}

func TestSyncCycleNewerMissingReadInvalidatesPositiveReuse(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	ids, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30}}, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	ss, _ := s.Store.Session(ctx, 1)
	if err = s.Store.RecordSyncFullCapture(ctx, 1, ss, 7, ids[0], now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.recordProfilePresence(ctx, 1, 7, false, now.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("INSERT INTO sync_refresh_items(cycle_id,profile_id,version_id) VALUES(?,?,?)", c.ID, 7, ids[0]); err != nil {
		t.Fatal(err)
	}
	if err = s.Store.reuseSyncRefresh(ctx, c); err != nil {
		t.Fatal(err)
	}
	var state string
	if err = s.Store.DB.QueryRow("SELECT state FROM sync_refresh_items WHERE cycle_id=?", c.ID).Scan(&state); err != nil || state != "pending" {
		t.Fatalf("positive receipt hid newer missing state %s %v", state, err)
	}
}

func TestSyncCycleFailedTargetDoesNotStarveOthers(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	ids, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30}, {"userId": 8, "age": 30}}, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range []int64{7, 8} {
		if _, err = s.Store.DB.Exec("INSERT INTO sync_refresh_items(cycle_id,profile_id,version_id) VALUES(?,?,?)", c.ID, id, ids[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.Store.DB.Exec("UPDATE sync_cycles SET stage='refresh' WHERE id=?", c.ID); err != nil {
		t.Fatal(err)
	}
	var calls []string
	s.Client.HTTP.Transport = handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("targetUserId")
		calls = append(calls, id)
		if id == "7" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		_ = json.NewEncoder(w).Encode(Profile{"userId": 8, "age": 30})
	})}
	if _, err = s.SyncCycleStep(ctx); err == nil {
		t.Fatal("source500 hidden")
	}
	*now = now.Add(s.Watcher.Config.WatchGap)
	if _, err = s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(calls, []string{"7", "8"}) {
		t.Fatalf("broken target monopolized slot %v", calls)
	}
	var state string
	if err = s.Store.DB.QueryRow("SELECT state FROM sync_refresh_items WHERE cycle_id=? AND profile_id=7", c.ID).Scan(&state); err != nil || state != "pending" {
		t.Fatalf("source error became missing %s %v", state, err)
	}
}

func TestSyncCycleSourceSwitchDuringGETDiscardsOldResponse(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	if _, err := s.startSyncCycle(ctx, 1, *now); err != nil {
		t.Fatal(err)
	}
	c := syncStatus(t, s)
	ids, err := s.Store.ArchiveViewed(ctx, 1, []Profile{{"userId": 7, "age": 30, "name": "before"}}, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("INSERT INTO sync_refresh_items(cycle_id,profile_id,version_id) VALUES(?,?,?)", c.ID, 7, ids[0]); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Store.DB.Exec("UPDATE sync_cycles SET stage='refresh' WHERE id=?", c.ID); err != nil {
		t.Fatal(err)
	}
	s.Client.HTTP.Transport = handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ss, e := s.Store.Session(ctx, 1)
		if e != nil {
			t.Fatal(e)
		}
		ss.Generation = "new-generation"
		if e = s.Store.SaveSession(ctx, 1, ss); e != nil {
			t.Fatal(e)
		}
		_ = json.NewEncoder(w).Encode(Profile{"userId": 7, "age": 30, "name": "stale response"})
	})}
	if _, err = s.SyncCycleStep(ctx); err == nil {
		t.Fatal("source switch accepted")
	}
	p, err := s.Store.Profile(ctx, 1, 7)
	if err != nil || p.Profile.String("name") != "before" {
		t.Fatalf("old reply archived %+v %v", p, err)
	}
	if _, err = s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	if syncStatus(t, s).Stage != "blocked" {
		t.Fatal("source switch did not block old cycle")
	}
}

func TestSyncCycleIncludesAllConnectedUnpausedOwners(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	for _, owner := range []int64{2, 3} {
		if err := s.Store.User(ctx, owner, "sync test"); err != nil {
			t.Fatal(err)
		}
		if err := s.Store.SaveSession(ctx, owner, Session{Token: "test", Refresh: "refresh", UserID: owner + 100, Generation: "source", Expires: now.Add(time.Hour).Unix()}); err != nil {
			t.Fatal(err)
		}
	}
	s.Store.Pause(ctx, 3, true)
	if _, err := s.SyncCycleStep(ctx); err != nil {
		t.Fatal(err)
	}
	for _, owner := range []int64{1, 2} {
		c, err := s.Store.SyncCycle(ctx, owner)
		if err != nil || c == nil || c.UserID != owner+100 {
			t.Fatalf("owner %d cycle %+v %v", owner, c, err)
		}
	}
	if c, err := s.Store.SyncCycle(ctx, 3); err != nil || c != nil {
		t.Fatalf("paused owner enrolled %+v %v", c, err)
	}
}

func TestSyncCycleFirstCollectionDoesNotWaitForCrossProcessPublicationLock(t *testing.T) {
	s, now := syncFixture(t)
	ctx := context.Background()
	unlock, acquired, err := s.Store.trySyncPublicationLock()
	if err != nil || !acquired {
		t.Fatalf("lock %v %v", acquired, err)
	}
	defer unlock()
	if started, err := s.startSyncCycle(ctx, 1, *now); err != nil || !started {
		t.Fatalf("first collection waited on in-flight send %v %v", started, err)
	}
}

func TestSyncCycleInitialCompletedAdoptionOnlyWhileFresh(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(map[bool]string{false: "fresh", true: "stale"}[stale], func(t *testing.T) {
			s, now := syncFixture(t)
			ctx := context.Background()
			j, err := s.Crawler.Request(ctx, 1, true, true)
			if err != nil {
				t.Fatal(err)
			}
			syncFinishSearch(t, s, SyncCycle{SearchRunID: j.RunID}, *now, Profile{"userId": 7, "age": 30})
			if stale {
				*now = now.Add(25 * time.Hour)
			}
			if started, err := s.startSyncCycle(ctx, 1, *now); err != nil || !started {
				t.Fatalf("start %v %v", started, err)
			}
			c := syncStatus(t, s)
			if (c.SearchRunID == j.RunID) == stale {
				t.Fatalf("completed adoption stale=%v old=%s current=%s", stale, j.RunID, c.SearchRunID)
			}
			if !stale {
				if _, err = s.SyncCycleStep(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err = s.SyncCycleStep(ctx); err != nil {
					t.Fatal(err)
				}
				if syncStatus(t, s).Stage != "draining" {
					t.Fatal("fresh completed hydration repeated")
				}
			}
		})
	}
}

func TestSyncCycleContinuousStartsAfterCollection(t *testing.T) {
	for _, stage := range []string{"draining", "publishing", "complete"} {
		t.Run(stage, func(t *testing.T) {
			s, now := syncFixture(t)
			s.Config.SyncCycleContinuous = true
			ctx := context.Background()
			if started, err := s.SyncCycleStep(ctx); err != nil || !started {
				t.Fatalf("first cycle: started=%v err=%v", started, err)
			}
			first := syncStatus(t, s)
			if started, err := s.startSyncCycle(ctx, 1, *now); err != nil || started {
				t.Fatalf("started during search: started=%v err=%v", started, err)
			}
			syncFinishSearch(t, s, first, *now, Profile{"userId": 7, "age": 30})
			if _, err := s.SyncCycleStep(ctx); err != nil {
				t.Fatal(err)
			}
			if started, err := s.startSyncCycle(ctx, 1, *now); err != nil || started {
				t.Fatalf("started before refresh cutoff: started=%v err=%v", started, err)
			}
			if _, err := s.SyncCycleStep(ctx); err != nil {
				t.Fatal(err)
			}
			prior := syncStatus(t, s)
			if prior.CollectedAt == 0 || prior.Stage != "draining" {
				t.Fatalf("collection cutoff missing: %+v", prior)
			}
			if stage != "draining" {
				if err := s.Store.syncCycleTransition(ctx, prior, stage, "", *now); err != nil {
					t.Fatal(err)
				}
			}
			unlock, locked, err := s.Store.trySyncPublicationLock()
			if err != nil || !locked {
				t.Fatalf("publication lock: locked=%v err=%v", locked, err)
			}
			defer unlock()
			*now = now.Add(time.Second)
			if started, err := s.SyncCycleStep(ctx); err != nil || !started {
				t.Fatalf("next cycle: started=%v err=%v", started, err)
			}
			next := syncStatus(t, s)
			if next.ID == prior.ID || next.SearchRunID == prior.SearchRunID || next.Stage != "search" || next.StartedAt >= prior.NextCycle {
				t.Fatalf("unexpected next collection: %+v", next)
			}
			if started, err := s.startSyncCycle(ctx, 1, *now); err != nil || started {
				t.Fatalf("started overlapping collection: started=%v err=%v", started, err)
			}
		})
	}
}
