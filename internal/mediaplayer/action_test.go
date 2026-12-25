package mediaplayer_test

import (
	"context"
	"slices"
	"testing"

	"songloft/internal/database/testutil"
	"songloft/internal/mediaplayer"
)

type fixedProvider struct{ devices []mediaplayer.Device }

func (p fixedProvider) MediaPlayerProviders(context.Context) []string { return []string{"miot"} }
func (p fixedProvider) ListMediaPlayers(context.Context, string) ([]mediaplayer.Device, error) {
	return p.devices, nil
}
func (p fixedProvider) ControlMediaPlayer(context.Context, string, string, mediaplayer.Action) error {
	return nil
}

func newFixtureService(t *testing.T, devices []mediaplayer.Device) *mediaplayer.Service {
	t.Helper()
	repo := testutil.OpenMemoryDB(t).MediaPlayerClientRepository()
	return mediaplayer.New(fixedProvider{devices: devices}, repo)
}

func TestQueueAndSeekActionValidation(t *testing.T) {
	queue := &mediaplayer.Queue{
		Songs:    []mediaplayer.QueueSong{{ID: 1, Title: "A"}, {ID: 2, Title: "B"}},
		Index:    1,
		PlayMode: "loop",
	}
	valid := []mediaplayer.Action{
		{Action: "set_queue", Queue: queue},
		{Action: "seek", Position: floatPtr(12.5)},
		{Action: "seek", Position: floatPtr(0)},
	}
	for _, action := range valid {
		if err := action.Validate(); err != nil {
			t.Fatalf("expected valid %+v, got %v", action, err)
		}
	}
	invalid := []mediaplayer.Action{
		{Action: "set_queue"},
		{Action: "set_queue", Queue: &mediaplayer.Queue{}},
		{Action: "set_queue", Queue: &mediaplayer.Queue{Songs: queue.Songs, Index: 2}},
		{Action: "set_queue", Queue: &mediaplayer.Queue{Songs: []mediaplayer.QueueSong{{ID: 1}}, Index: 0}},
		{Action: "set_queue", Queue: &mediaplayer.Queue{Songs: queue.Songs, Index: 0, PlayMode: "bogus"}},
		{Action: "set_queue", Queue: queue, Position: floatPtr(1)},
		{Action: "seek"},
		{Action: "seek", Position: floatPtr(-1)},
		{Action: "seek", Position: floatPtr(3), Queue: queue},
		{Action: "play", Queue: queue},
		{Action: "play", Volume: floatPtr(2)},
	}
	for _, action := range invalid {
		if err := action.Validate(); err == nil {
			t.Fatalf("expected invalid %+v", action)
		}
	}
}

func TestStateKeepsCastCapabilities(t *testing.T) {
	state := mediaplayer.State{
		Available:    true,
		Capabilities: []string{"play", "seek", "set_queue", "set_volume", "bogus"},
	}
	// normalized() is unexported: round-trip through the service snapshot.
	s := newFixtureService(t, []mediaplayer.Device{{
		ID: "speaker:01", Name: "Speaker", Type: "speaker", State: state,
	}})
	snapshot, err := s.List(t.Context())
	if err != nil || len(snapshot.Devices) != 1 {
		t.Fatalf("snapshot = %+v, %v", snapshot, err)
	}
	got := snapshot.Devices[0].Capabilities
	if !slices.Contains(got, "set_queue") || !slices.Contains(got, "seek") || !slices.Contains(got, "play") {
		t.Fatalf("cast capabilities dropped: %v", got)
	}
	if !slices.Contains(got, "set_volume") || slices.Contains(got, "bogus") {
		t.Fatalf("capabilities = %v", got)
	}
}

func floatPtr(v float64) *float64 { return &v }
