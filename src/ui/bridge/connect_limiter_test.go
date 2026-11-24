package bridge

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	whatsmeow "github.com/aldinokemal/go-whatsapp-web-multidevice/infrastructure/whatsapp"
)

func TestConnectAttemptsDeduplicatedAcrossEntrypoints(t *testing.T) {
	s := &Service{reconnectSlots: make(chan struct{}, 1)}
	started, finish, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var calls atomic.Int32
	go func() {
		done <- s.runWithConnectSlot(context.Background(), "a", "rpc", func() error {
			calls.Add(1)
			close(started)
			<-finish
			return nil
		})
	}()
	<-started
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := s.runWithConnectSlot(context.Background(), "a", "other", func() error { calls.Add(1); return nil })
			if !errors.Is(err, whatsmeow.ErrDeviceConnectInProgress) {
				t.Errorf("duplicate error: %v", err)
			}
		}()
	}
	wg.Wait()
	close(finish)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || len(s.reconnectSlots) != 0 {
		t.Fatal("duplicate execution or leaked slot")
	}
	if err := s.runWithConnectSlot(context.Background(), "a", "retry", func() error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestBackgroundReservationReusedWithoutNestedSlot(t *testing.T) {
	s := &Service{reconnectSlots: make(chan struct{}, 1)}
	ctx, release, err := s.reserveBackgroundConnect(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var calls int
	if err := s.runWithConnectSlot(ctx, "a", "background", func() error { calls++; return nil }); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || len(s.reconnectSlots) != 1 {
		t.Fatal("reservation not reused")
	}
	if err := s.runWithConnectSlot(context.Background(), "a", "rpc", func() error { return nil }); !errors.Is(err, whatsmeow.ErrDeviceConnectInProgress) {
		t.Fatalf("duplicate: %v", err)
	}
}

func TestBackgroundReservationCancellationReleasesClaim(t *testing.T) {
	s := &Service{reconnectSlots: make(chan struct{}, 1)}
	s.reconnectSlots <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, release, err := s.reserveBackgroundConnect(ctx, "a")
	if !errors.Is(err, context.Canceled) || release != nil {
		t.Fatalf("cancel result: %v", err)
	}
	if _, found := s.connectAttempts.Load("a"); found {
		t.Fatal("leaked claim")
	}
	if len(s.reconnectSlots) != 1 {
		t.Fatal("changed occupied slot")
	}
}

func TestConnectSlotTimeoutAndFailurePermitRetry(t *testing.T) {
	s := &Service{cfg: Config{ReconnectQueueTimeout: time.Millisecond}, reconnectSlots: make(chan struct{}, 1)}
	s.reconnectSlots <- struct{}{}
	if err := s.runWithConnectSlot(context.Background(), "a", "rpc", func() error { t.Error("unexpected connect"); return nil }); !errors.Is(err, errConnectQueueFull) {
		t.Fatalf("queue: %v", err)
	}
	<-s.reconnectSlots
	failure := errors.New("dial failed")
	if err := s.runWithConnectSlot(context.Background(), "a", "rpc", func() error { return failure }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err := s.runWithConnectSlot(context.Background(), "a", "retry", func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if len(s.reconnectSlots) != 0 {
		t.Fatal("leaked slot")
	}
}

func TestReservationDoesNotBypassAnotherAccountLimit(t *testing.T) {
	s := &Service{cfg: Config{ReconnectQueueTimeout: time.Millisecond}, reconnectSlots: make(chan struct{}, 1)}
	ctx, release, err := s.reserveBackgroundConnect(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := s.runWithConnectSlot(ctx, "b", "other", func() error { t.Error("bypassed slot"); return nil }); !errors.Is(err, errConnectQueueFull) {
		t.Fatal(err)
	}
}

func TestReleasedReservationCannotBypassLimit(t *testing.T) {
	s := &Service{cfg: Config{ReconnectQueueTimeout: time.Millisecond}, reconnectSlots: make(chan struct{}, 1)}
	ctx, release, err := s.reserveBackgroundConnect(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	release()
	release()
	s.reconnectSlots <- struct{}{}
	if err := s.runWithConnectSlot(ctx, "a", "stale", func() error { t.Error("stale reservation bypassed limit"); return nil }); !errors.Is(err, errConnectQueueFull) {
		t.Fatal(err)
	}
}

func TestScheduledReconnectWaitsBeforeAccountLoadAndHonorsOffline(t *testing.T) {
	s := &Service{reconnectSlots: make(chan struct{}, 1), reconnecting: make(map[string]time.Time), explicitOffline: make(map[string]time.Time)}
	loaded := make(chan struct{}, 1)
	s.accountContextForReconnect = func(ctx context.Context, _ string) (context.Context, error) {
		loaded <- struct{}{}
		return ctx, nil
	}
	s.reconnectSlots <- struct{}{}
	s.scheduleReconnect("a", "test")
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := s.connectAttempts.Load("a"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background did not queue")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-loaded:
		t.Fatal("loaded account before admission")
	default:
	}
	s.mu.Lock()
	s.explicitOffline["a"] = time.Now()
	s.mu.Unlock()
	<-s.reconnectSlots
	for {
		s.mu.RLock()
		_, pending := s.reconnecting["a"]
		s.mu.RUnlock()
		if !pending {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background did not release")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-loaded:
		t.Fatal("reconnected explicitly offline account")
	default:
	}
	if len(s.reconnectSlots) != 0 {
		t.Fatal("leaked reservation")
	}
}
