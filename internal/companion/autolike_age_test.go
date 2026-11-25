package companion

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestAutoFireFallbackRanksWholeFeedBeforeDispatch(t *testing.T) {
	f := newAutoFixture(t)
	ctx := context.Background()
	s := f.worker.Service.Store
	f.add(t, 1, 2, 23, true)
	f.add(t, 1, 9, 22, false)
	f.add(t, 1, 7, 18, false)
	f.add(t, 1, 1, 23, false)
	f.feedPages = map[string][]Profile{"1": {f.full[1], f.full[9]}, "2": {f.full[7]}}
	fire := int64(1)
	f.fire = &fire
	if _, err := s.ConfigureReactionMessagePolicy(ctx, 1, ReactionMessagePolicyConfig{
		Mode: "first", Templates: []string{"Привет!"}, SuperBeforeAge: 23, OrdinaryWhenNoFire: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.worker.Start(ctx, 1, "series", 3); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		f.step(t)
		f.now = f.now.Add(11 * time.Second)
	}
	if len(f.sent) != 0 {
		t.Fatal("sent before completing discovery", f.sent)
	}
	f.step(t)
	fire = 0
	for range 2 {
		f.now = f.now.Add(61 * time.Second)
		f.step(t)
	}
	if want := []int64{7, 9, 1}; !reflect.DeepEqual(f.sent, want) {
		t.Fatalf("sent %v, want %v", f.sent, want)
	}
	var kinds string
	if err := s.DB.QueryRow(`SELECT group_concat(reaction_type) FROM (SELECT reaction_type FROM reaction_message_intents ORDER BY action_id)`).Scan(&kinds); err != nil || kinds != "3,1,1" {
		t.Fatal("wrong reaction sequence", kinds, err)
	}
}

func TestAutoAgeRangeAppliesToFavorites(t *testing.T) {
	for _, tc := range []struct{ age, minimum int64 }{{0, 0}, {17, 0}, {18, 0}, {25, 0}, {26, 0}, {20, 21}, {21, 21}} {
		t.Run(fmt.Sprintf("age_%d_min_%d", tc.age, tc.minimum), func(t *testing.T) {
			f := newAutoFixture(t)
			f.add(t, 1, 81, tc.age, true)
			filters := DefaultFeedFilters()
			filters.AgeMin, filters.AgeMax = tc.minimum, 25
			raw, _ := json.Marshal(filters)
			if _, err := f.worker.Service.Store.DB.Exec("UPDATE feed_filters SET applied_json=? WHERE owner_id=1", string(raw)); err != nil {
				t.Fatal(err)
			}
			if err := f.worker.Start(context.Background(), 1, "series", 1); err != nil {
				t.Fatal(err)
			}
			f.step(t)
			want := 0
			if tc.age >= 18 && tc.age >= tc.minimum && tc.age <= 25 {
				want = 1
			}
			if len(f.sent) != want {
				t.Fatalf("age %d sent reactions: %v", tc.age, f.sent)
			}
		})
	}
}

func TestAutoSendsSelectedZeroTo25Query(t *testing.T) {
	f := newAutoFixture(t)
	filters := DefaultFeedFilters()
	filters.AgeMin, filters.AgeMax = 0, 25
	raw, _ := json.Marshal(filters)
	if _, err := f.worker.Service.Store.DB.Exec("UPDATE feed_filters SET applied_json=? WHERE owner_id=1", string(raw)); err != nil {
		t.Fatal(err)
	}
	seen := false
	f.hook = func(r *http.Request) {
		if r.URL.Path == "/user/getUsers" {
			seen = true
			if r.URL.Query().Get("ageMin") != "0" || r.URL.Query().Get("ageMax") != "25" {
				t.Fatal("auto did not use personal filter", r.URL.RawQuery)
			}
		}
	}
	if err := f.worker.Start(context.Background(), 1, "series", 1); err != nil {
		t.Fatal(err)
	}
	f.step(t)
	if !seen {
		t.Fatal("personal feed not requested")
	}
}
