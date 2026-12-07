package croc

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type dropProxy struct {
	listener net.Listener
	target   string
	reject   atomic.Bool

	mu    sync.Mutex
	conns []net.Conn
}

func startDropProxy(t *testing.T, target string) *dropProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &dropProxy{
		listener: ln,
		target:   target,
	}
	go p.serve()
	t.Cleanup(func() {
		_ = ln.Close()
		p.dropActive()
	})
	return p
}

func (p *dropProxy) addr() string {
	return p.listener.Addr().String()
}

func (p *dropProxy) serve() {
	for {
		clientConn, err := p.listener.Accept()
		if err != nil {
			return
		}
		if p.reject.Load() {
			_ = clientConn.Close()
			continue
		}
		serverConn, err := net.DialTimeout("tcp", p.target, 2*time.Second)
		if err != nil {
			_ = clientConn.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, clientConn, serverConn)
		p.mu.Unlock()
		go func() {
			defer clientConn.Close()
			defer serverConn.Close()
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, _ = io.Copy(serverConn, clientConn)
			}()
			go func() {
				defer wg.Done()
				_, _ = io.Copy(clientConn, serverConn)
			}()
			wg.Wait()
		}()
	}
}

func (p *dropProxy) dropActive() {
	p.mu.Lock()
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (p *dropProxy) outage(d time.Duration) {
	p.reject.Store(true)
	p.dropActive()
	time.Sleep(d)
	p.reject.Store(false)
}

func sha256DropTestFile(t *testing.T, path string) [32]byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return sha256.Sum256(data)
}

func TestReconnectDropSenderReceiverAndBoth(t *testing.T) {
	scenarios := []struct {
		name         string
		dropSender   bool
		dropReceiver bool
	}{
		{name: "sender_drop", dropSender: true},
		{name: "receiver_drop", dropReceiver: true},
		{name: "both_drop", dropSender: true, dropReceiver: true},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			tempFile, cleanup := createTestFile(t, 2*1024*1024)
			defer cleanup()
			receivedFile := filepath.Base(tempFile)
			_ = os.Remove(receivedFile)
			defer os.Remove(receivedFile)

			controlPort, stopRelay := startReconnectRelay(t)
			defer stopRelay()
			relayAddr := net.JoinHostPort("127.0.0.1", controlPort)

			senderProxy := startDropProxy(t, relayAddr)
			receiverProxy := startDropProxy(t, relayAddr)

			secret := fmt.Sprintf("drop-%s-%d-%d", sc.name, time.Now().UnixNano(), rand.Intn(10000))
			sender, err := newTestClient(Options{
				IsSender:       true,
				SharedSecret:   secret,
				Debug:          true,
				RelayAddress:   senderProxy.addr(),
				RelayPassword:  "pass123",
				NoPrompt:       true,
				DisableLocal:   true,
				Curve:          "siec",
				Overwrite:      true,
				GitIgnore:      false,
				NoCompress:     true,
				NoMultiplexing: true,
				ThrottleUpload: "512K",
			})
			require.NoError(t, err)

			filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{tempFile}, false, false, []string{})
			require.NoError(t, err)

			receiver, err := newTestClient(Options{
				IsSender:       false,
				SharedSecret:   secret,
				Debug:          true,
				RelayAddress:   receiverProxy.addr(),
				RelayPassword:  "pass123",
				NoPrompt:       true,
				DisableLocal:   true,
				Curve:          "siec",
				Overwrite:      true,
				NoCompress:     true,
				NoMultiplexing: true,
			})
			require.NoError(t, err)

			errc := make(chan error, 2)
			go func() {
				errc <- sender.Send(filesInfo, emptyFolders, totalFolders)
			}()
			go func() {
				if err := waitHashed(sender); err != nil {
					errc <- err
					return
				}
				errc <- receiver.Receive()
			}()

			dropped := make(chan struct{})
			go func() {
				defer close(dropped)
				ok := waitForReconnectCondition(10*time.Second, func() bool {
					return sender.lifecycleSnapshot().FileTransferred && sender.connection(1) != nil
				})
				if !ok {
					return
				}
				time.Sleep(150 * time.Millisecond)
				var wg sync.WaitGroup
				if sc.dropSender {
					wg.Go(func() { senderProxy.outage(500 * time.Millisecond) })
				}
				if sc.dropReceiver {
					wg.Go(func() { receiverProxy.outage(500 * time.Millisecond) })
				}
				wg.Wait()
			}()

			for range 2 {
				select {
				case runErr := <-errc:
					require.NoError(t, runErr)
				case <-time.After(30 * time.Second):
					t.Fatal("transfer timed out after simulated drop")
				}
			}
			<-dropped

			assert.Equal(t, sha256DropTestFile(t, tempFile), sha256DropTestFile(t, receivedFile))
		})
	}
}

func TestCommHalfOpenPipeReadDeadline(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	clientComm := comm.New(c1)
	_, err := clientComm.ReceiveWithDeadline(time.Now().Add(100 * time.Millisecond))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timeout")
}

func TestReconnectOutOfPhaseAndFileInfoDropKeepsSameRoom(t *testing.T) {
	tempFile, cleanup := createTestFile(t, 2*1024*1024)
	defer cleanup()
	receivedFile := filepath.Base(tempFile)
	_ = os.Remove(receivedFile)
	defer os.Remove(receivedFile)

	controlPort, stopRelay := startReconnectRelay(t)
	defer stopRelay()
	relayAddr := net.JoinHostPort("127.0.0.1", controlPort)

	senderProxy := startDropProxy(t, relayAddr)
	receiverProxy := startDropProxy(t, relayAddr)

	secret := fmt.Sprintf("outofphase-%d-%d", time.Now().UnixNano(), rand.Intn(10000))
	sender, err := newTestClient(Options{
		IsSender:       true,
		SharedSecret:   secret,
		Debug:          true,
		RelayAddress:   senderProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		Overwrite:      true,
		GitIgnore:      false,
		NoCompress:     true,
		NoMultiplexing: true,
		ThrottleUpload: "512K",
	})
	require.NoError(t, err)
	sender.reconnectCandidateHandshakeTimeout = 800 * time.Millisecond
	sender.controlReadTimeout = 1500 * time.Millisecond
	sender.dataReadTimeout = 1500 * time.Millisecond

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{tempFile}, false, false, []string{})
	require.NoError(t, err)

	receiver, err := newTestClient(Options{
		IsSender:       false,
		SharedSecret:   secret,
		Debug:          true,
		RelayAddress:   receiverProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		Overwrite:      true,
		NoCompress:     true,
		NoMultiplexing: true,
	})
	require.NoError(t, err)
	receiver.reconnectCandidateHandshakeTimeout = 800 * time.Millisecond
	receiver.controlReadTimeout = 1500 * time.Millisecond
	receiver.dataReadTimeout = 1500 * time.Millisecond

	errc := make(chan error, 2)
	go func() {
		errc <- sender.Send(filesInfo, emptyFolders, totalFolders)
	}()
	go func() {
		if err := waitHashed(sender); err != nil {
			errc <- err
			return
		}
		errc <- receiver.Receive()
	}()

	dropped := make(chan struct{})
	go func() {
		defer close(dropped)
		ok := waitForReconnectCondition(10*time.Second, func() bool {
			return sender.lifecycleSnapshot().FileTransferred && sender.connection(1) != nil
		})
		if !ok {
			return
		}
		// Out-of-phase outage: Receiver is offline long enough for Sender to
		// time out at least once waiting in nextReconnectRoom, then Receiver
		// comes back and we drop again right as SenderInfo is being exchanged.
		receiverProxy.outage(2200 * time.Millisecond)
		if waitForReconnectCondition(10*time.Second, func() bool {
			return receiver.reconnecting.Load() && receiver.lifecycleSnapshot().ChannelSecured
		}) {
			senderProxy.outage(400 * time.Millisecond)
		}
	}()

	for range 2 {
		select {
		case runErr := <-errc:
			require.NoError(t, runErr)
		case <-time.After(45 * time.Second):
			t.Fatal("transfer timed out after out-of-phase reconnect drop")
		}
	}
	<-dropped

	assert.Equal(t, sha256DropTestFile(t, tempFile), sha256DropTestFile(t, receivedFile))
}


func TestReconnectIPPortSwitchRoaming(t *testing.T) {
	controlPort, stopRelay := startReconnectRelay(t)
	defer stopRelay()
	relayAddr := net.JoinHostPort("127.0.0.1", controlPort)

	deadListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadAddr := deadListener.Addr().String()
	_ = deadListener.Close()

	senderProxy := startDropProxy(t, relayAddr)
	receiverProxy := startDropProxy(t, relayAddr)

	tempDir := t.TempDir()
	sendDir := filepath.Join(tempDir, "send")
	recvDir := filepath.Join(tempDir, "recv")
	require.NoError(t, os.MkdirAll(sendDir, 0o755))
	require.NoError(t, os.MkdirAll(recvDir, 0o755))
	t.Chdir(recvDir)

	tempFile := filepath.Join(sendDir, "roam.bin")
	receivedFile := filepath.Join(recvDir, "roam.bin")
	payload := make([]byte, 4*1024*1024)
	_, err = rand.New(rand.NewSource(42)).Read(payload)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(tempFile, payload, 0o600))

	secret := fmt.Sprintf("roam-secret-%d", time.Now().UnixNano())
	sender, err := newTestClient(Options{
		IsSender:       true,
		SharedSecret:   secret,
		RelayAddress:   senderProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoCompress:     true,
		NoMultiplexing: true,
		Overwrite:      true,
		Transport:      TransportRelay,
	})
	require.NoError(t, err)
	sender.dataReadTimeout = 750 * time.Millisecond
	sender.controlReadTimeout = 1500 * time.Millisecond
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second
	sender.reconnectMaxDuration = 30 * time.Second
	sender.rememberReconnectRelayAddress(deadAddr)
	sender.rememberReconnectRelayAddress(relayAddr)

	receiver, err := newTestClient(Options{
		IsSender:       false,
		SharedSecret:   secret,
		RelayAddress:   receiverProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
		Overwrite:      true,
	})
	require.NoError(t, err)
	receiver.dataReadTimeout = 750 * time.Millisecond
	receiver.controlReadTimeout = 1500 * time.Millisecond
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second
	receiver.reconnectMaxDuration = 30 * time.Second
	receiver.rememberReconnectRelayAddress(deadAddr)
	receiver.rememberReconnectRelayAddress(relayAddr)

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{tempFile}, false, false, nil)
	require.NoError(t, err)

	errc := make(chan error, 2)
	go func() { errc <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
	go func() { errc <- receiver.Receive() }()

	// Simulate Wi-Fi change: old proxy/IP dies permanently, peers must race to relayAddr.
	go func() {
		if waitForReconnectCondition(15*time.Second, func() bool {
			return sender.activeTransferStarted()
		}) {
			time.Sleep(150 * time.Millisecond)
			senderProxy.reject.Store(true)
			senderProxy.dropActive()
			receiverProxy.reject.Store(true)
			receiverProxy.dropActive()
		}
	}()

	for range 2 {
		select {
		case runErr := <-errc:
			require.NoError(t, runErr)
		case <-time.After(45 * time.Second):
			t.Fatal("transfer timed out during IP/port roaming")
		}
	}
	assert.Equal(t, sha256DropTestFile(t, tempFile), sha256DropTestFile(t, receivedFile))
}

func TestReconnectThreeConsecutiveDropsWithSync(t *testing.T) {
	controlPort, stopRelay := startReconnectRelay(t)
	defer stopRelay()
	relayAddr := net.JoinHostPort("127.0.0.1", controlPort)

	senderProxy := startDropProxy(t, relayAddr)
	receiverProxy := startDropProxy(t, relayAddr)

	tempDir := t.TempDir()
	sendDir := filepath.Join(tempDir, "send")
	recvDir := filepath.Join(tempDir, "recv")
	require.NoError(t, os.MkdirAll(sendDir, 0o755))
	require.NoError(t, os.MkdirAll(recvDir, 0o755))
	t.Chdir(recvDir)

	file1 := filepath.Join(sendDir, "a.bin")
	file2 := filepath.Join(sendDir, "b.bin")
	p1 := make([]byte, 3*1024*1024)
	p2 := make([]byte, 3*1024*1024)
	rng := rand.New(rand.NewSource(99))
	_, _ = rng.Read(p1)
	_, _ = rng.Read(p2)
	require.NoError(t, os.WriteFile(file1, p1, 0o600))
	require.NoError(t, os.WriteFile(file2, p2, 0o600))

	secret := fmt.Sprintf("sync-3drop-%d", time.Now().UnixNano())
	sender, err := newTestClient(Options{
		IsSender:       true,
		SharedSecret:   secret,
		RelayAddress:   senderProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoCompress:     true,
		NoMultiplexing: true,
		Overwrite:      true,
		Sync:           true,
		Transport:      TransportRelay,
	})
	require.NoError(t, err)
	sender.dataReadTimeout = 750 * time.Millisecond
	sender.controlReadTimeout = 1500 * time.Millisecond
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second
	sender.reconnectMaxDuration = 30 * time.Second

	receiver, err := newTestClient(Options{
		IsSender:       false,
		SharedSecret:   secret,
		RelayAddress:   receiverProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
		Overwrite:      true,
		Sync:           true,
	})
	require.NoError(t, err)
	receiver.dataReadTimeout = 750 * time.Millisecond
	receiver.controlReadTimeout = 1500 * time.Millisecond
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second
	receiver.reconnectMaxDuration = 30 * time.Second

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{file1, file2}, false, false, nil)
	require.NoError(t, err)

	errc := make(chan error, 2)
	go func() { errc <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
	go func() { errc <- receiver.Receive() }()

	go func() {
		// Drop #1: early in file 1
		if waitForReconnectCondition(15*time.Second, func() bool {
			return sender.activeTransferStarted()
		}) {
			time.Sleep(100 * time.Millisecond)
			senderProxy.outage(400 * time.Millisecond)
		}
		// Drop #2: mid-way after epoch >= 1
		if waitForReconnectCondition(15*time.Second, func() bool {
			return sender.reconnectEpoch.Load() >= 1 && sender.activeTransferStarted()
		}) {
			time.Sleep(100 * time.Millisecond)
			receiverProxy.outage(400 * time.Millisecond)
		}
		// Drop #3: during/after second file transition
		if waitForReconnectCondition(15*time.Second, func() bool {
			return sender.reconnectEpoch.Load() >= 2 && sender.activeTransferStarted()
		}) {
			senderProxy.outage(400 * time.Millisecond)
		}
	}()

	for range 2 {
		select {
		case runErr := <-errc:
			require.NoError(t, runErr)
		case <-time.After(45 * time.Second):
			t.Fatal("sync transfer timed out after 3 consecutive drops")
		}
	}

	assert.Equal(t, sha256DropTestFile(t, file1), sha256DropTestFile(t, filepath.Join(recvDir, "a.bin")))
	assert.Equal(t, sha256DropTestFile(t, file2), sha256DropTestFile(t, filepath.Join(recvDir, "b.bin")))
}

func TestReconnectNoGoroutineLeak(t *testing.T) {
	// Allow any prior test goroutines to settle.
	time.Sleep(150 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	TestReconnectDropSenderReceiverAndBoth(t)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseline+4 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	assert.LessOrEqual(t, runtime.NumGoroutine(), baseline+4, "goroutine leak detected after reconnect")
}

func TestReconnectSyncDropWithNonEmptyTargetFolder(t *testing.T) {
	controlPort, stopRelay := startReconnectRelay(t)
	defer stopRelay()
	relayAddr := net.JoinHostPort("127.0.0.1", controlPort)

	senderProxy := startDropProxy(t, relayAddr)
	receiverProxy := startDropProxy(t, relayAddr)

	tempDir := t.TempDir()
	sendDir := filepath.Join(tempDir, "send")
	recvDir := filepath.Join(tempDir, "recv")
	require.NoError(t, os.MkdirAll(filepath.Join(sendDir, "New folder"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(recvDir, "New folder"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(recvDir, "New folder", "old.txt"), []byte("stale"), 0o600))
	t.Chdir(recvDir)

	dataFile := filepath.Join(sendDir, "payload.bin")
	payload := make([]byte, 2*1024*1024)
	_, err := rand.New(rand.NewSource(99)).Read(payload)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dataFile, payload, 0o600))

	// Provide a single "y\n" on stdin for the first empty-folder overwrite prompt.
	// If reconnect prompts again, GetInputContext will not have another "y".
	origStdin := os.Stdin
	rStdin, wStdin, err := os.Pipe()
	require.NoError(t, err)
	os.Stdin = rStdin
	defer func() {
		os.Stdin = origStdin
		_ = rStdin.Close()
	}()
	_, err = wStdin.WriteString("y\n")
	require.NoError(t, err)
	require.NoError(t, wStdin.Close())

	secret := fmt.Sprintf("sync-empty-drop-%d", time.Now().UnixNano())
	sender, err := newTestClient(Options{
		IsSender:       true,
		SharedSecret:   secret,
		RelayAddress:   senderProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
		Sync:           true,
		Transport:      TransportRelay,
	})
	require.NoError(t, err)
	sender.dataReadTimeout = 750 * time.Millisecond
	sender.controlReadTimeout = 1500 * time.Millisecond
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second
	sender.reconnectMaxDuration = 30 * time.Second

	receiver, err := newTestClient(Options{
		IsSender:       false,
		SharedSecret:   secret,
		RelayAddress:   receiverProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
		Overwrite:      true,
		Sync:           true,
	})
	require.NoError(t, err)
	receiver.dataReadTimeout = 750 * time.Millisecond
	receiver.controlReadTimeout = 1500 * time.Millisecond
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second
	receiver.reconnectMaxDuration = 30 * time.Second

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{sendDir}, false, false, nil)
	require.NoError(t, err)
	require.NotEmpty(t, emptyFolders)

	errc := make(chan error, 2)
	go func() { errc <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
	go func() { errc <- receiver.Receive() }()

	go func() {
		if waitForReconnectCondition(15*time.Second, func() bool {
			return sender.activeTransferStarted() && sender.connection(1) != nil
		}) {
			time.Sleep(100 * time.Millisecond)
			receiverProxy.outage(400 * time.Millisecond)
		}
	}()

	for range 2 {
		select {
		case runErr := <-errc:
			require.NoError(t, runErr)
		case <-time.After(45 * time.Second):
			t.Fatal("sync transfer with empty folder timed out after reconnect drop")
		}
	}

	assert.Equal(t, sha256DropTestFile(t, dataFile), sha256DropTestFile(t, filepath.Join(recvDir, "send", "payload.bin")))
	assert.Equal(t, sender.reconnectEpoch.Load(), receiver.reconnectEpoch.Load())
}

func TestReconnectEpochDesyncRecovery(t *testing.T) {
	relay := startTestRelay(t, 1)
	relayAddr := relay.address

	sender, err := New(Options{
		IsSender:       true,
		SharedSecret:   "epoch-desync-secret",
		RelayAddress:   relayAddr,
		RelayPassword:  "pass123",
		DisableLocal:   true,
		NoPrompt:       true,
		Curve:          "siec",
		NoMultiplexing: true,
	})
	require.NoError(t, err)
	sender.nextReconnectRoom = "base-reconnect-room"
	sender.reconnectEpoch.Store(2)
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second

	receiver, err := New(Options{
		IsSender:       false,
		SharedSecret:   "epoch-desync-secret",
		RelayAddress:   relayAddr,
		RelayPassword:  "pass123",
		DisableLocal:   true,
		NoPrompt:       true,
		Curve:          "siec",
		NoMultiplexing: true,
	})
	require.NoError(t, err)
	receiver.nextReconnectRoom = "base-reconnect-room"
	receiver.reconnectEpoch.Store(1)
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second

	errc := make(chan error, 2)
	go func() { errc <- sender.senderReconnectRelayAttempt(1) }()
	go func() { errc <- receiver.receiverReconnectRelayAttempt(1) }()

	for range 2 {
		select {
		case runErr := <-errc:
			require.NoError(t, runErr)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out recovering from reconnectEpoch desync")
		}
	}

	assert.Equal(t, uint64(1), sender.reconnectEpoch.Load())
	assert.Equal(t, uint64(1), receiver.reconnectEpoch.Load())
	assert.Equal(t, sender.Options.RoomName, receiver.Options.RoomName)
	assert.NotNil(t, receiver.Pake)
}

func TestReconnectHandshakeHardDeadlineIgnoresPings(t *testing.T) {
	c, err := New(Options{
		IsSender:     false,
		SharedSecret: "ping-hang-secret",
		DisableLocal: true,
		NoPrompt:     true,
		Curve:        "siec",
	})
	require.NoError(t, err)
	c.reconnecting.Store(true)
	c.reconnectHandshakeDeadline = 250 * time.Millisecond
	c.controlReadTimeout = 5 * time.Second
	c.updateLifecycle(func(state *transferLifecycle) { state.ChannelSecured = true })

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	c.setConnection(0, comm.New(clientConn))

	stopPings := make(chan struct{})
	defer close(stopPings)
	go func() {
		peer := comm.New(serverConn)
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := peer.Send([]byte{1}); err != nil {
					return
				}
			case <-stopPings:
				return
			}
		}
	}()

	start := time.Now()
	err = c.transfer()
	elapsed := time.Since(start)
	require.Error(t, err)
	assert.True(t, isTransferDisconnectError(err), "expected transferDisconnectError, got %v", err)
	assert.Less(t, elapsed, 2*time.Second, "hard deadline should abort despite continuous pings")
}

func TestReconnectSyncWithEmptyFolderAndResumeAcrossRelaySwitch(t *testing.T) {
	relay := startTestRelay(t, 1)
	relayAddr := relay.address
	receiverProxy := startDropProxy(t, relayAddr)

	tempDir := t.TempDir()
	sendDir := filepath.Join(tempDir, "send")
	recvDir := filepath.Join(tempDir, "recv")
	require.NoError(t, os.MkdirAll(filepath.Join(sendDir, "empty-sub"), 0o755))
	require.NoError(t, os.MkdirAll(recvDir, 0o755))
	t.Chdir(recvDir)

	dataFile := filepath.Join(sendDir, "payload.bin")
	payload := bytes.Repeat([]byte("sync-resume-drop-"), 128*1024)
	require.NoError(t, os.WriteFile(dataFile, payload, 0o644))

	sender, err := New(Options{
		IsSender:       true,
		SharedSecret:   "sync-resume-drop-secret",
		RelayAddress:   relayAddr,
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
		Sync:           true,
	})
	require.NoError(t, err)
	sender.dataReadTimeout = 750 * time.Millisecond
	sender.controlReadTimeout = 1500 * time.Millisecond
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second
	sender.reconnectHandshakeDeadline = 3 * time.Second
	sender.reconnectMaxDuration = 30 * time.Second

	receiver, err := New(Options{
		IsSender:       false,
		SharedSecret:   "sync-resume-drop-secret",
		RelayAddress:   receiverProxy.addr(),
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
		Overwrite:      true,
		Sync:           true,
		Resume:         true,
	})
	require.NoError(t, err)
	receiver.dataReadTimeout = 750 * time.Millisecond
	receiver.controlReadTimeout = 1500 * time.Millisecond
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second
	receiver.reconnectHandshakeDeadline = 3 * time.Second
	receiver.reconnectMaxDuration = 30 * time.Second

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{sendDir}, false, false, nil)
	require.NoError(t, err)
	require.NotEmpty(t, emptyFolders)

	errc := make(chan error, 2)
	go func() { errc <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
	go func() { errc <- receiver.Receive() }()

	go func() {
		if waitForReconnectCondition(15*time.Second, func() bool {
			return sender.activeTransferStarted() && sender.connection(1) != nil
		}) {
			time.Sleep(100 * time.Millisecond)
			receiverProxy.outage(400 * time.Millisecond)
		}
	}()

	for range 2 {
		select {
		case runErr := <-errc:
			require.NoError(t, runErr)
		case <-time.After(45 * time.Second):
			t.Fatal("sync+resume transfer timed out after reconnect drop")
		}
	}

	assert.Equal(t, sha256DropTestFile(t, dataFile), sha256DropTestFile(t, filepath.Join(recvDir, "send", "payload.bin")))
	info, statErr := os.Stat(filepath.Join(recvDir, "send", "empty-sub"))
	require.NoError(t, statErr)
	assert.True(t, info.IsDir())
}

func TestReconnectConvergesAcrossDifferentPoolRelays(t *testing.T) {
	relayA := startTestRelay(t, 2)
	relayB := startTestRelay(t, 2)

	sender, err := New(Options{
		IsSender:       true,
		SharedSecret:   "pool-converge-secret",
		RelayAddress:   relayA.address,
		RelayPassword:  "pass123",
		PublicRelay:    true,
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
	})
	require.NoError(t, err)
	sender.nextReconnectRoom = "pool-converge-room"
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second
	sender.setRelayControlRoute(relayA.address, "", false)
	sender.rememberReconnectRelayAddress(relayB.address)

	receiver, err := New(Options{
		IsSender:       false,
		SharedSecret:   "pool-converge-secret",
		RelayAddress:   relayB.address,
		RelayPassword:  "pass123",
		PublicRelay:    true,
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
	})
	require.NoError(t, err)
	receiver.nextReconnectRoom = "pool-converge-room"
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second
	receiver.setRelayControlRoute(relayB.address, "", false)
	receiver.rememberReconnectRelayAddress(relayA.address)

	// Verify PublicRelay includes pool relays, while custom relay does not.
	pubCandidates := sender.reconnectRelayCandidates(true)
	assert.Equal(t, relayA.address, pubCandidates[0])
	assert.Contains(t, pubCandidates, "1.getcroc.com:9009")
	assert.Contains(t, pubCandidates, "4.getcroc.com:9009")

	customClient, err := New(Options{
		IsSender:     true,
		SharedSecret: "custom-relay-secret",
		RelayAddress: "127.0.0.1:9999",
		PublicRelay:  false,
	})
	require.NoError(t, err)
	customCandidates := customClient.reconnectRelayCandidates(true)
	assert.NotContains(t, customCandidates, "1.getcroc.com:9009")

	sendErrCh := make(chan error, 1)
	recvErrCh := make(chan error, 1)
	go func() { sendErrCh <- sender.senderReconnectRelayAttempt(1) }()
	go func() { recvErrCh <- receiver.receiverReconnectRelayAttempt(1) }()

	for range 2 {
		select {
		case err := <-sendErrCh:
			require.NoError(t, err)
		case err := <-recvErrCh:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for sender and receiver to converge on pool relay")
		}
	}

	senderRoute, _ := sender.currentRelayControlRoute()
	receiverRoute, _ := receiver.currentRelayControlRoute()
	assert.Equal(t, senderRoute, receiverRoute)
}

func TestReconnectSequentialRelayAvoidsAdmissionRejection(t *testing.T) {
	relay := startTestRelay(t, 1)

	// Create a listener that immediately closes without speaking the relay protocol
	// to simulate a failing/unreachable primary candidate before falling back.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadAddr := ln.Addr().String()
	require.NoError(t, ln.Close())

	sender, err := New(Options{
		IsSender:       true,
		SharedSecret:   "seq-relay-secret",
		RelayAddress:   deadAddr,
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
	})
	require.NoError(t, err)
	sender.nextReconnectRoom = "seq-room"
	sender.reconnectEpoch.Store(1)
	sender.setActiveRelayAddress(deadAddr)
	sender.rememberReconnectRelayAddress(relay.address)
	sender.rememberReconnectRelayAddress("192.168.1.3:9009")

	// Roaming candidates should exclude stale private LAN IP when initialRelayAddress is not private.
	roamingCandidates := sender.reconnectRelayCandidates(true)
	assert.NotContains(t, roamingCandidates, "192.168.1.3:9009")
	assert.Contains(t, roamingCandidates, relay.address)

	receiver, err := New(Options{
		IsSender:       false,
		SharedSecret:   "seq-relay-secret",
		RelayAddress:   relay.address,
		RelayPassword:  "pass123",
		NoPrompt:       true,
		DisableLocal:   true,
		Curve:          "siec",
		NoMultiplexing: true,
	})
	require.NoError(t, err)
	receiver.nextReconnectRoom = "seq-room"
	receiver.reconnectEpoch.Store(1)
	receiver.setActiveRelayAddress(relay.address)

	errCh := make(chan error, 2)
	go func() {
		errCh <- sender.reconnectRelayAttempt(1, func(conn *comm.Comm) error {
			return conn.Send([]byte("ping-seq"))
		})
	}()
	go func() {
		errCh <- receiver.reconnectRelayAttempt(1, func(conn *comm.Comm) error {
			for {
				msg, recvErr := conn.Receive()
				if recvErr != nil {
					return recvErr
				}
				if bytes.Equal(msg, []byte{1}) {
					continue
				}
				if string(msg) != "ping-seq" {
					return fmt.Errorf("unexpected handshake payload: %q", string(msg))
				}
				return nil
			}
		})
	}()

	for range 2 {
		require.NoError(t, <-errCh)
	}
	relayAddr, _ := sender.currentRelayControlRoute()
	assert.Equal(t, relay.address, relayAddr)
}

func TestReconnectRetriesOnFlateCorruptInput(t *testing.T) {
	c, err := New(Options{
		IsSender:     false,
		SharedSecret: "flate-corrupt-secret",
		DisableLocal: true,
		NoPrompt:     true,
		Curve:        "siec",
	})
	require.NoError(t, err)
	c.reconnecting.Store(true)
	c.nextReconnectRoom = "flate-room"
	c.reconnectVersion = ReconnectVersion
	c.peerReconnectVersion = ReconnectVersion
	c.Key = nil
	c.updateLifecycle(func(state *transferLifecycle) { state.ChannelSecured = true })

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	c.setConnection(0, comm.New(clientConn))

	go func() {
		peer := comm.New(serverConn)
		// Send non-deflate bytes to trigger `decompress message: ... flate: corrupt input`.
		_ = peer.Send([]byte("not-a-valid-deflate-stream"))
	}()

	err = c.transfer()
	require.Error(t, err)
	assert.True(t, isTransferDisconnectError(err), "expected transferDisconnectError for flate corrupt input, got %v", err)
	assert.True(t, c.canRetryTransferUntil(err, 1, time.Now().Add(10*time.Second)))
}


func TestReconnectThreeConsecutiveDropsPinnedRelayAndModes(t *testing.T) {
	assert.GreaterOrEqual(t, defaultDataReadTimeout, 30*time.Second)
	assert.GreaterOrEqual(t, defaultControlReadTimeout, 40*time.Second)
	assert.GreaterOrEqual(t, defaultReconnectHandshakeDeadline, 20*time.Second)
	assert.Equal(t, 750*time.Millisecond, reconnectBackoff(1))
	assert.Equal(t, 750*time.Millisecond, reconnectBackoff(5))

	relay := startTestRelay(t, 1)

	for _, tc := range []struct {
		name   string
		sync   bool
		resume bool
	}{
		{name: "standard"},
		{name: "sync", sync: true},
		{name: "resume", resume: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender, err := New(Options{
				IsSender:       true,
				SharedSecret:   "three-drop-" + tc.name,
				RelayAddress:   relay.address,
				RelayPassword:  "pass123",
				NoPrompt:       true,
				DisableLocal:   true,
				Curve:          "siec",
				NoMultiplexing: true,
				PublicRelay:    true,
				Sync:           tc.sync,
				Resume:         tc.resume,
			})
			require.NoError(t, err)
			sender.nextReconnectRoom = "three-drop-room-" + tc.name
			sender.setActiveRelayAddress(relay.address)

			receiver, err := New(Options{
				IsSender:       false,
				SharedSecret:   "three-drop-" + tc.name,
				RelayAddress:   relay.address,
				RelayPassword:  "pass123",
				NoPrompt:       true,
				DisableLocal:   true,
				Curve:          "siec",
				NoMultiplexing: true,
				PublicRelay:    true,
				Sync:           tc.sync,
				Resume:         tc.resume,
			})
			require.NoError(t, err)
			receiver.nextReconnectRoom = "three-drop-room-" + tc.name
			receiver.setActiveRelayAddress(relay.address)

			sender.setActiveRelayAddress("203.0.113.10:9009")
			assert.Equal(t, []string{"203.0.113.10:9009"}, sender.reconnectRelayCandidates(false))
			sender.reconnectRelayMu.Lock()
			sender.activeRelayAddress = ""
			sender.reconnectRelayMu.Unlock()
			sender.Options.PublicRelay = false
			receiver.Options.PublicRelay = false

			// Simulate 3 consecutive drops:
			// 1: Receiver drop, 2: Sender drop, 3: Mid-large-file drop.
			for drop := 1; drop <= 3; drop++ {
				sender.reconnectEpoch.Store(uint64(drop))
				receiver.reconnectEpoch.Store(uint64(drop))
				sender.reconnecting.Store(true)
				receiver.reconnecting.Store(true)
				receiver.peerInlineMetadata = true

				start := time.Now()
				errCh := make(chan error, 2)
				go func() {
					errCh <- sender.reconnectRelayAttempt(drop, func(conn *comm.Comm) error {
						return conn.Send([]byte(fmt.Sprintf("drop-%d", drop)))
					})
				}()
				go func() {
					errCh <- receiver.reconnectRelayAttempt(drop, func(conn *comm.Comm) error {
						for {
							msg, recvErr := conn.Receive()
							if recvErr != nil {
								return recvErr
							}
							if bytes.Equal(msg, []byte{1}) {
								continue
							}
							if string(msg) != fmt.Sprintf("drop-%d", drop) {
								return fmt.Errorf("unexpected handshake payload: %q", string(msg))
							}
							return nil
						}
					})
				}()

				for range 2 {
					require.NoError(t, <-errCh)
				}
				assert.Less(t, time.Since(start), 5*time.Second, "drop %d reconnect should complete under 5s", drop)

				// Verify Receiver does not fall back to "waiting for file list..." during reconnect.
				require.NoError(t, receiver.finishDataTransportActivation())
				assert.Equal(t, len(receiveStatusReconnecting), receiver.receiveStatusWidth)
			}
		})
	}
}
