package bridge

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/aldinokemal/go-whatsapp-web-multidevice/infrastructure/whatsapp"
	"github.com/sirupsen/logrus"
)

var errConnectQueueFull = errors.New("connect queue full")

type reservedConnectSlotKey struct{}
type reservedConnectSlot struct {
	service   *Service
	accountID string
	waited    time.Duration
	active    atomic.Bool
}

func (s *Service) claimConnectAttempt(accountID string) (func(), error) {
	if _, loaded := s.connectAttempts.LoadOrStore(accountID, struct{}{}); loaded {
		return nil, whatsapp.ErrDeviceConnectInProgress
	}
	return func() { s.connectAttempts.Delete(accountID) }, nil
}

// Background work waits before loading clients or consulting account stores.
// The reservation is scoped to this service/account to avoid nested acquisition.
func (s *Service) reserveBackgroundConnect(ctx context.Context, accountID string) (context.Context, func(), error) {
	releaseAttempt, err := s.claimConnectAttempt(accountID)
	if err != nil {
		return nil, nil, err
	}
	start := time.Now()
	if s.reconnectSlots != nil {
		select {
		case s.reconnectSlots <- struct{}{}:
		case <-ctx.Done():
			releaseAttempt()
			return nil, nil, ctx.Err()
		}
	}
	logrus.WithFields(logrus.Fields{"account_id": accountID, "queue_wait_ms": time.Since(start).Milliseconds(),
		"operation": "background reconnect"}).Debug("WhatsApp connect slot acquired")
	reservation := &reservedConnectSlot{service: s, accountID: accountID, waited: time.Since(start)}
	reservation.active.Store(true)
	release := func() {
		if !reservation.active.Swap(false) {
			return
		}
		if s.reconnectSlots != nil {
			<-s.reconnectSlots
		}
		releaseAttempt()
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, nil, err
	}
	return context.WithValue(ctx, reservedConnectSlotKey{}, reservation), release, nil
}

func (s *Service) acquireConnectSlot(ctx context.Context, accountID, operation string) (func(), error) {
	if s == nil || s.reconnectSlots == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	queueTimeout := s.cfg.ReconnectQueueTimeout
	if queueTimeout <= 0 {
		queueTimeout = 3 * time.Second
	}
	queueCtx, cancel := context.WithTimeout(ctx, queueTimeout)
	select {
	case s.reconnectSlots <- struct{}{}:
		return func() {
			<-s.reconnectSlots
			cancel()
		}, nil
	case <-queueCtx.Done():
		err := queueCtx.Err()
		cancel()
		if errors.Is(err, context.DeadlineExceeded) {
			err = fmt.Errorf("%w after %s", errConnectQueueFull, queueTimeout)
		}
		logrus.WithError(err).WithFields(logrus.Fields{
			"account_id": accountID,
			"operation":  operation,
			"timeout":    queueTimeout.String(),
		}).Warn("WhatsApp connect skipped: connect queue full")
		return nil, err
	}
}

func (s *Service) connectWithSlot(ctx context.Context, inst *whatsapp.DeviceInstance, accountID, operation string, timeout time.Duration) error {
	if inst == nil {
		return fmt.Errorf("account client is nil")
	}
	return s.runWithConnectSlot(ctx, accountID, operation, func() error {
		return inst.ConnectWithTimeout(ctx, timeout, operation)
	})
}

func (s *Service) runWithConnectSlot(ctx context.Context, accountID, operation string, connect func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s == nil {
		return observeConnectAttempt(accountID, operation, 0, connect)
	}
	reserved, _ := ctx.Value(reservedConnectSlotKey{}).(*reservedConnectSlot)
	if reserved != nil && reserved.service == s && reserved.accountID == accountID && reserved.active.Load() {
		return observeConnectAttempt(accountID, operation, reserved.waited, connect)
	}
	releaseAttempt, err := s.claimConnectAttempt(accountID)
	if err != nil {
		return err
	}
	defer releaseAttempt()
	start := time.Now()
	release, err := s.acquireConnectSlot(ctx, accountID, operation)
	if err != nil {
		return err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return err
	}
	return observeConnectAttempt(accountID, operation, time.Since(start), connect)
}

func observeConnectAttempt(accountID, operation string, waited time.Duration, connect func() error) error {
	start := time.Now()
	err := connect()
	fields := logrus.Fields{"account_id": accountID, "operation": operation,
		"queue_wait_ms": waited.Milliseconds(), "connect_ms": time.Since(start).Milliseconds(),
		"success": err == nil}
	// Never log raw errors here: proxy dial errors may contain credentials.
	if err != nil || time.Since(start) >= 5*time.Second || waited >= time.Second {
		logrus.WithFields(fields).Info("WhatsApp connect attempt finished")
	}
	return err
}
