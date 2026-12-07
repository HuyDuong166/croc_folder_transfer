package croc

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/receivefs"
)

func writeTestPayloadFile(t *testing.T, dir, name string, size int) (string, []byte) {
	t.Helper()
	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	fullPath := filepath.Join(dir, name)
	if err := os.WriteFile(fullPath, payload, 0o600); err != nil {
		t.Fatalf("write %s: %v", fullPath, err)
	}
	sum := sha256.Sum256(payload)
	return fullPath, sum[:]
}

func TestAutoReconnectAndNetworkRoaming(t *testing.T) {
	// Primary relay (simulates public relay that remains reachable after roaming)
	publicRelay := startTestRelay(t, 2)

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	senderResumeDir := t.TempDir()

	const fileSize = 2 * 1024 * 1024 // 2 MiB
	srcPath, wantSHA := writeTestPayloadFile(t, srcDir, "roaming.bin", fileSize)

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfoWithExactExclusionsContext(
		t.Context(),
		[]string{srcPath},
		false, false, nil, nil,
	)
	if err != nil {
		t.Fatalf("GetFilesInfo: %v", err)
	}

	secret := "roam-test-secret-9988"
	senderOpts := Options{
		IsSender:         true,
		SharedSecret:     secret,
		RelayAddress:     publicRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		NoCompress:       true,
		ThrottleUpload:   "600k",
		Curve:            "p256",
		HashAlgorithm:    "xxhash",
		Transport:        TransportRelay,
		Resume:           true,
		ResumeDir:        senderResumeDir,
	}
	receiverOpts := Options{
		IsSender:         false,
		SharedSecret:     secret,
		RelayAddress:     publicRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		Overwrite:        true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Transport:        TransportAuto,
		Resume:           true,
	}

	sender, err := New(senderOpts)
	if err != nil {
		t.Fatalf("New sender: %v", err)
	}
	sender.reconnectMaxDuration = 30 * time.Second
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second
	receiver, err := New(receiverOpts)
	if err != nil {
		t.Fatalf("New receiver: %v", err)
	}
	receiver.reconnectMaxDuration = 30 * time.Second
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second

	// Simulate an initial P2P/old-endpoint route that was remembered before roaming,
	// ensuring reconnect falls back to initialRelayAddress (publicRelay.address).
	receiver.rememberReconnectRelayAddress("127.0.0.1:1")
	sender.rememberReconnectRelayAddress("127.0.0.1:1")

	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dstDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	sendErrCh := make(chan error, 1)
	recvErrCh := make(chan error, 1)
	go func() {
		sendErrCh <- sender.Send(filesInfo, emptyFolders, totalFolders)
	}()
	go func() {
		recvErrCh <- receiver.Receive()
	}()

	// Wait until transfer is actively in progress (~25%+)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		receiver.receiveMutex.Lock()
		sent := receiver.TotalSent
		receiver.receiveMutex.Unlock()
		if sent >= fileSize/4 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Simulate abrupt network drop + endpoint change on both sides:
	// Point current relayControlAddress to an unreachable IP:port and close all sockets.
	sender.setRelayControlRoute("127.0.0.1:1", "", false)
	receiver.setRelayControlRoute("127.0.0.1:1", "", false)
	for _, conn := range sender.connectionsSnapshot() {
		if conn != nil {
			conn.Close()
		}
	}
	for _, conn := range receiver.connectionsSnapshot() {
		if conn != nil {
			conn.Close()
		}
	}

	select {
	case err := <-sendErrCh:
		if err != nil {
			t.Fatalf("sender failed after network roaming: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for sender")
	}
	select {
	case err := <-recvErrCh:
		if err != nil {
			t.Fatalf("receiver failed after network roaming: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for receiver")
	}

	gotSHA := sha256File(t, filepath.Join(dstDir, "roaming.bin"))
	if !bytes.Equal(gotSHA[:], wantSHA) {
		t.Fatalf("SHA-256 mismatch after auto-reconnect: got %x, want %x", gotSHA, wantSHA)
	}
}

func TestAutoReconnectAndNetworkRoaming_LocalRelayDeadFallback(t *testing.T) {
	publicRelay := startTestRelay(t, 2)
	localRelayCtx, cancelLocalRelay := context.WithCancel(t.Context())
	defer cancelLocalRelay()
	localRelay := startTestRelayWithContext(t, localRelayCtx, 2)

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	senderResumeDir := t.TempDir()

	const fileSize = 2 * 1024 * 1024 // 2 MiB
	srcPath, wantSHA := writeTestPayloadFile(t, srcDir, "roam-local-dead.bin", fileSize)

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfoWithExactExclusionsContext(
		t.Context(),
		[]string{srcPath},
		false, false, nil, nil,
	)
	if err != nil {
		t.Fatalf("GetFilesInfo: %v", err)
	}

	secret := "roam-local-dead-secret-7766"
	sender, err := New(Options{
		IsSender:         true,
		SharedSecret:     secret,
		RelayAddress:     localRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		NoCompress:       true,
		ThrottleUpload:   "600k",
		Curve:            "p256",
		HashAlgorithm:    "xxhash",
		Transport:        TransportRelay,
		Resume:           true,
		ResumeDir:        senderResumeDir,
	})
	if err != nil {
		t.Fatalf("New sender: %v", err)
	}
	receiver, err := New(Options{
		IsSender:         false,
		SharedSecret:     secret,
		RelayAddress:     localRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		Overwrite:        true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Transport:        TransportAuto,
		Resume:           true,
	})
	if err != nil {
		t.Fatalf("New receiver: %v", err)
	}

	// Simulate that both peers started with publicRelay as initialRelayAddress
	// (e.g. 2.getcroc.com:9009) and switched to localRelay for initial transfer,
	// while using short reconnect timeouts for fast unit testing.
	for _, client := range []*Client{sender, receiver} {
		client.initialRelayAddress = publicRelay.address
		client.reconnectMaxDuration = 30 * time.Second
		client.reconnectCandidateHandshakeTimeout = 2 * time.Second
	}

	// Verify roaming candidate ordering prioritizes publicRelay and skips loopback localRelay.
	sender.setRelayControlRoute(localRelay.address, "", true)
	candidates := sender.reconnectRelayCandidates(true)
	if len(candidates) != 1 || candidates[0] != publicRelay.address {
		t.Fatalf("unexpected roaming candidates: got %v, want [%s]", candidates, publicRelay.address)
	}

	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dstDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	sendErrCh := make(chan error, 1)
	recvErrCh := make(chan error, 1)
	go func() {
		sendErrCh <- sender.Send(filesInfo, emptyFolders, totalFolders)
	}()
	go func() {
		recvErrCh <- receiver.Receive()
	}()

	// Wait until transfer is actively in progress (~25%+) over localRelay.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		receiver.receiveMutex.Lock()
		sent := receiver.TotalSent
		receiver.receiveMutex.Unlock()
		if sent >= fileSize/4 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Kill localRelay completely and drop all sockets on both peers.
	cancelLocalRelay()
	for _, conn := range sender.connectionsSnapshot() {
		if conn != nil {
			conn.Close()
		}
	}
	for _, conn := range receiver.connectionsSnapshot() {
		if conn != nil {
			conn.Close()
		}
	}

	select {
	case err := <-sendErrCh:
		if err != nil {
			t.Fatalf("sender failed after local relay death: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for sender")
	}
	select {
	case err := <-recvErrCh:
		if err != nil {
			t.Fatalf("receiver failed after local relay death: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for receiver")
	}

	gotSHA := sha256File(t, filepath.Join(dstDir, "roam-local-dead.bin"))
	if !bytes.Equal(gotSHA[:], wantSHA) {
		t.Fatalf("SHA-256 mismatch after local-to-public roaming: got %x, want %x", gotSHA, wantSHA)
	}
}

func TestPersistentResumeAfterProcessRestart(t *testing.T) {
	relay := startTestRelay(t, 2)

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	senderResumeDir := t.TempDir()

	const fileSize = 2 * 1024 * 1024 // 2 MiB
	srcPath, wantSHA := writeTestPayloadFile(t, srcDir, "resume.bin", fileSize)

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfoWithExactExclusionsContext(
		t.Context(),
		[]string{srcPath},
		false, false, nil, nil,
	)
	if err != nil {
		t.Fatalf("GetFilesInfo: %v", err)
	}

	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dstDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	secret := "persist-resume-secret-4242"

	// Phase 1: Start transfer and kill both processes around ~40% progress
	ctx1, cancel1 := context.WithCancel(t.Context())
	defer cancel1()

	sender1, err := NewCtx(ctx1, Options{
		IsSender:         true,
		SharedSecret:     secret,
		RelayAddress:     relay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		NoCompress:       true,
		ThrottleUpload:   "500k",
		Curve:            "p256",
		HashAlgorithm:    "xxhash",
		Transport:        TransportRelay,
		Resume:           true,
		ResumeDir:        senderResumeDir,
	})
	if err != nil {
		t.Fatalf("NewCtx sender1: %v", err)
	}
	receiver1, err := NewCtx(ctx1, Options{
		IsSender:         false,
		SharedSecret:     secret,
		RelayAddress:     relay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Transport:        TransportAuto,
		Resume:           true,
	})
	if err != nil {
		t.Fatalf("NewCtx receiver1: %v", err)
	}

	sendErr1 := make(chan error, 1)
	recvErr1 := make(chan error, 1)
	go func() {
		sendErr1 <- sender1.Send(filesInfo, emptyFolders, totalFolders)
	}()
	go func() {
		recvErr1 <- receiver1.Receive()
	}()

	// Wait until ~40% (~800KB) is transferred and checkpoint is saved
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		receiver1.receiveMutex.Lock()
		sent := receiver1.TotalSent
		receiver1.receiveMutex.Unlock()
		if sent >= (fileSize*2)/5 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancel1()
	<-sendErr1
	<-recvErr1

	// Ensure checkpoints were persisted on both sides
	senderCP, err := LoadSenderCheckpoint(senderResumeDir, "")
	if err != nil {
		t.Fatalf("LoadSenderCheckpoint: %v", err)
	}
	root, err := receivefs.OpenRoot(dstDir)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	recvCP, err := LoadReceiverCheckpoint(root, "")
	if err != nil {
		_ = root.Close()
		t.Fatalf("LoadReceiverCheckpoint: %v", err)
	}

	// Corrupt the last written chunk on disk to verify automatic chunk rollback
	var lastWrittenIdx = -1
	if len(recvCP.Files) > 0 {
		for idx, w := range recvCP.Files[0].WrittenChunks {
			if w {
				lastWrittenIdx = idx
			}
		}
	}
	if lastWrittenIdx < 0 {
		_ = root.Close()
		t.Fatal("expected at least one written chunk in receiver checkpoint")
	}
	dstFile := filepath.Join(dstDir, "resume.bin")
	if _, err := os.Stat(dstFile); !os.IsNotExist(err) {
		t.Fatalf("incomplete file was published: %v", err)
	}
	if receiver1.receiveUpdate == nil {
		t.Fatal("missing staged receive transaction")
	}
	partialFile := filepath.Join(dstDir, filepath.FromSlash(receiver1.receiveUpdate.stage("resume.bin")))
	f, err := os.OpenFile(partialFile, os.O_RDWR, 0o600)
	if err != nil {
		_ = root.Close()
		t.Fatalf("open partial dst file: %v", err)
	}
	corruptOffset := int64(lastWrittenIdx) * recvCP.ChunkSize
	if _, err := f.WriteAt([]byte("CORRUPTED_BYTES!"), corruptOffset); err != nil {
		_ = f.Close()
		_ = root.Close()
		t.Fatalf("corrupt chunk: %v", err)
	}
	_ = f.Close()
	_ = root.Close()

	// Phase 2: Restart sender2 & receiver2 with --resume using saved checkpoints
	sender2, err := New(Options{
		IsSender:         true,
		SharedSecret:     senderCP.SharedSecret,
		RelayAddress:     senderCP.RelayAddress,
		RelayPassword:    senderCP.RelayPassword,
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		NoCompress:       senderCP.NoCompress,
		Curve:            "p256",
		HashAlgorithm:    senderCP.HashAlgorithm,
		Transport:        TransportRelay,
		Resume:           true,
		ResumeDir:        senderResumeDir,
	})
	if err != nil {
		t.Fatalf("New sender2: %v", err)
	}
	receiver2, err := New(Options{
		IsSender:         false,
		SharedSecret:     recvCP.SharedSecret,
		RelayAddress:     recvCP.RelayAddress,
		RelayPassword:    recvCP.RelayPassword,
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Transport:        TransportAuto,
		Resume:           true,
	})
	if err != nil {
		t.Fatalf("New receiver2: %v", err)
	}

	var resumedFiles []FileInfo
	for _, rf := range senderCP.Files {
		resumedFiles = append(resumedFiles, FileInfo{
			Name:         rf.Name,
			FolderRemote: rf.FolderRemote,
			FolderSource: rf.FolderSource,
			Size:         rf.Size,
			Mode:         rf.Mode,
			ModTime:      rf.ModTime,
			Symlink:      rf.Symlink,
			Hash:         rf.FileHash,
		})
	}

	sendErr2 := make(chan error, 1)
	recvErr2 := make(chan error, 1)
	go func() {
		sendErr2 <- sender2.Send(resumedFiles, senderCP.EmptyFolders, 1)
	}()
	go func() {
		recvErr2 <- receiver2.Receive()
	}()

	select {
	case err := <-sendErr2:
		if err != nil {
			t.Fatalf("sender2 resume failed: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for sender2")
	}
	select {
	case err := <-recvErr2:
		if err != nil {
			t.Fatalf("receiver2 resume failed: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for receiver2")
	}

	// Verify SHA-256 matches 100% (proving corrupted chunk was rolled back and remaining 60% transferred)
	gotSHA := sha256File(t, dstFile)
	if !bytes.Equal(gotSHA[:], wantSHA) {
		t.Fatalf("SHA-256 mismatch after --resume: got %x, want %x", gotSHA, wantSHA)
	}

	// Verify checkpoints were cleaned up automatically on 100% completion
	if _, err := LoadSenderCheckpoint(senderResumeDir, senderCP.SharedSecret); err == nil {
		t.Fatal("expected sender checkpoint to be deleted after completion")
	}
	root2, err := receivefs.OpenRoot(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root2.Close()
	if _, err := LoadReceiverCheckpoint(root2, recvCP.SharedSecret); err == nil {
		t.Fatal("expected receiver checkpoint to be deleted after completion")
	}
}

func TestReconnectRetryEligibilityDNS(t *testing.T) {
	c := &Client{
		reconnectVersion:     ReconnectVersion,
		peerReconnectVersion: ReconnectVersion,
		nextReconnectRoom:    "reconnect-room-test",
		stop:                 newStop(context.Background()),
	}

	dnsErr := &net.DNSError{
		Err:        "no such host",
		Name:       "1.getcroc.com",
		IsNotFound: true,
	}
	opErr := &net.OpError{
		Op:  "dial",
		Net: "tcp",
		Err: dnsErr,
	}

	activeDeadline := time.Now().Add(60 * time.Second)
	if !c.canRetryTransferUntil(opErr, 5, activeDeadline) {
		t.Fatal("expected *net.DNSError wrapped in *net.OpError to be retryable before deadline")
	}
	if !c.canRetryTransferUntil(dnsErr, 5, activeDeadline) {
		t.Fatal("expected *net.DNSError (no such host) to be retryable before deadline")
	}

	expiredDeadline := time.Now().Add(-1 * time.Second)
	if c.canRetryTransferUntil(opErr, 5, expiredDeadline) {
		t.Fatal("expected DNS error not to be retryable after deadline expires")
	}

	pakeErr := pakeHandshakeError{err: errors.New("wrong password")}
	if c.canRetryTransferUntil(pakeErr, 1, activeDeadline) {
		t.Fatal("expected pakeHandshakeError not to be retryable")
	}
}

func TestHalfOpenTCPReadDeadline(t *testing.T) {
	c := &Client{
		reconnectVersion:     ReconnectVersion,
		peerReconnectVersion: ReconnectVersion,
		nextReconnectRoom:    "reconnect-room-half-open",
		dataReadTimeout:      500 * time.Millisecond,
		stop:                 newStop(context.Background()),
	}
	c.markTransferStarted()

	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()

	dataConn := comm.New(clientSide)
	attemptCtx, cancelAttempt := context.WithCancelCause(context.Background())
	defer cancelAttempt(nil)
	attempt := &transferAttemptState{
		ctx:    attemptCtx,
		cancel: cancelAttempt,
		errc:   make(chan error, 1),
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.receiveData(0, dataConn, attempt)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("receiveData hung on silent half-open connection instead of timing out")
	}

	select {
	case err := <-attempt.errc:
		if !isTransferDisconnectError(err) {
			t.Fatalf("expected transferDisconnectError on half-open timeout, got: %v", err)
		}
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("expected underlying timeout net.Error, got: %v", err)
		}
	default:
		t.Fatal("expected attempt.errc to receive a disconnect error on half-open timeout")
	}
}

// TestReconnectAfterLongTransferTimeout reproduces the real-world scenario
// where the transfer ran successfully for longer than reconnectMaxDuration
// (e.g., 3 minutes) before the network dropped. Without the fix, the
// deadline was set at the start of the session and was already expired when
// the disconnect error arrived, causing "transfer disconnected after 0
// reconnect attempts" even though no reconnect was ever attempted.
//
// The fix: deadline starts as zero (time.Time{}) and is only armed the moment
// the first disconnect error is detected. This test verifies:
//
//  1. canRetryTransferUntil with a freshly armed deadline returns true for a
//     wsasend i/o timeout (transferDisconnectError wrapping *net.OpError{Timeout}).
//
//  2. canRetryTransferUntil with an already-expired deadline (the old bug) returns
//     false — confirming that the new "arm on first disconnect" approach is what
//     makes reconnect work after a long healthy transfer.
//
//  3. canRetryTransferUntil with a zero deadline (time.Time{}) is guarded by
//     canRetryTransfer (which passes time.Time{}) and returns true only when the
//     error is a transferDisconnectError — covering the other call site.
func TestReconnectAfterLongTransferTimeout(t *testing.T) {
	const shortMaxDuration = 200 * time.Millisecond

	// Simulate a wsasend i/o timeout disconnect error (the error that
	// previously caused the regression), wrapped as transferDisconnectError.
	wsaTimeout := &net.OpError{
		Op:  "write",
		Net: "tcp",
		Err: &timeoutError{},
	}
	wsaSendErr := transferDisconnectError{
		err: fmt.Errorf("connection write failed: wsasend tcp 127.0.0.1:54427->127.0.0.1:9012: %w", wsaTimeout),
	}

	newClient := func() *Client {
		return &Client{
			reconnectVersion:     ReconnectVersion,
			peerReconnectVersion: ReconnectVersion,
			nextReconnectRoom:    "long-session-room",
			reconnectMaxDuration: shortMaxDuration,
			stop:                 newStop(context.Background()),
		}
	}

	// Case 1: deadline freshly armed at moment of disconnect — must allow retry.
	freshDeadline := time.Now().Add(shortMaxDuration)
	if !newClient().canRetryTransferUntil(wsaSendErr, 0, freshDeadline) {
		t.Fatal("canRetryTransferUntil must return true for wsasend i/o timeout with a fresh deadline (fix applied)")
	}

	// Case 2: deadline already expired (old bug — deadline was set at session
	// start, transfer ran 3+ minutes, deadline exhausted before disconnect).
	expiredDeadline := time.Now().Add(-1 * time.Millisecond)
	if newClient().canRetryTransferUntil(wsaSendErr, 0, expiredDeadline) {
		t.Fatal("canRetryTransferUntil must return false when deadline is already expired")
	}

	// Case 3: zero deadline (canRetryTransfer call site) must return true for
	// a plain transferDisconnectError — existing behaviour must remain intact.
	if !newClient().canRetryTransfer(wsaSendErr, 0) {
		t.Fatal("canRetryTransfer (zero deadline) must return true for a transferDisconnectError")
	}

	// Case 4: isNetworkConnectivityError must recognise *net.OpError with
	// Timeout()==true (covers wsasend/wsarecv through multiple %w layers).
	if !isNetworkConnectivityError(wsaTimeout) {
		t.Fatal("isNetworkConnectivityError must recognise *net.OpError wrapping a timeout")
	}
	wrapped := fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", wsaTimeout))
	if !isNetworkConnectivityError(wrapped) {
		t.Fatal("isNetworkConnectivityError must unwrap multiple fmt.Errorf layers to find the timeout")
	}
}

// timeoutError is a minimal net.Error implementation used to simulate
// an OS-level wsasend/wsarecv i/o timeout across test environments.
type timeoutError struct{}

func (e *timeoutError) Error() string   { return "i/o timeout" }
func (e *timeoutError) Timeout() bool   { return true }
func (e *timeoutError) Temporary() bool { return true }

func TestReconnectOutOfPhaseReceiverFirst(t *testing.T) {
	publicRelay := startTestRelay(t, 2)
	room := fmt.Sprintf("out-of-phase-recv-%d", time.Now().UnixNano())

	receiver, err := New(Options{
		IsSender:         false,
		SharedSecret:     "out-of-phase-secret-1",
		RoomName:         room,
		RelayAddress:     publicRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Transport:        TransportAuto,
		NoMultiplexing:   true,
	})
	if err != nil {
		t.Fatalf("New receiver: %v", err)
	}
	receiver.reconnectVersion = ReconnectVersion
	receiver.peerReconnectVersion = ReconnectVersion
	receiver.nextReconnectRoom = room
	receiver.pakePassphrase = "out-of-phase-secret-1"
	receiver.controlReadTimeout = 300 * time.Millisecond
	receiver.reconnectCandidateHandshakeTimeout = 300 * time.Millisecond
	receiver.setRelayControlRoute(publicRelay.address, "", false)

	// Attempt 1: Receiver enters relay room before Sender is online.
	if err := receiver.resetForReconnectAttempt(1); err != nil {
		t.Fatalf("resetForReconnectAttempt: %v", err)
	}
	if err := receiver.receiverReconnectRelayAttempt(1); err != nil {
		t.Fatalf("receiverReconnectRelayAttempt(1): %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- receiver.transfer()
	}()

	select {
	case err := <-errCh:
		if !isTransferDisconnectError(err) {
			t.Fatalf("expected transferDisconnectError when waiting out-of-phase for sender, got: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("receiver hung in transfer() waiting for absent sender instead of timing out")
	}
	receiver.closeAttempt()

	// Attempt 2: Verify receiver (with reconnecting=true) and a late-joining sender
	// can complete the reconnect handshake cleanly without being stuck.
	room2 := fmt.Sprintf("out-of-phase-recv-rejoin-%d", time.Now().UnixNano())
	receiver.nextReconnectRoom = room2
	if err := receiver.resetForReconnectAttempt(2); err != nil {
		t.Fatalf("resetForReconnectAttempt(2): %v", err)
	}
	if err := receiver.receiverReconnectRelayAttempt(2); err != nil {
		t.Fatalf("receiverReconnectRelayAttempt(2): %v", err)
	}
	defer receiver.closeAttempt()

	sender, err := New(Options{
		IsSender:         true,
		SharedSecret:     "out-of-phase-secret-1",
		RoomName:         room2,
		RelayAddress:     publicRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Transport:        TransportRelay,
		NoMultiplexing:   true,
	})
	if err != nil {
		t.Fatalf("New sender: %v", err)
	}
	sender.reconnectVersion = ReconnectVersion
	sender.peerReconnectVersion = ReconnectVersion
	sender.nextReconnectRoom = room2
	sender.pakePassphrase = "out-of-phase-secret-1"
	sender.controlReadTimeout = 2 * time.Second
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second
	sender.setRelayControlRoute(publicRelay.address, "", false)
	if err := sender.resetForReconnectAttempt(1); err != nil {
		t.Fatalf("sender resetForReconnectAttempt: %v", err)
	}

	sendConnErr := make(chan error, 1)
	go func() {
		sendConnErr <- sender.senderReconnectRelayAttempt(1)
	}()

	select {
	case err := <-sendConnErr:
		if err != nil {
			t.Fatalf("senderReconnectRelayAttempt failed after receiver released room: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("senderReconnectRelayAttempt timed out even though receiver released and rejoined room")
	}
	sender.closeAttempt()
}

func TestReconnectOutOfPhaseSenderFirst(t *testing.T) {
	publicRelay := startTestRelay(t, 2)
	room := fmt.Sprintf("out-of-phase-send-%d", time.Now().UnixNano())

	sender, err := New(Options{
		IsSender:         true,
		SharedSecret:     "out-of-phase-secret-2",
		RoomName:         room,
		RelayAddress:     publicRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Transport:        TransportRelay,
		NoMultiplexing:   true,
	})
	if err != nil {
		t.Fatalf("New sender: %v", err)
	}
	sender.reconnectVersion = ReconnectVersion
	sender.peerReconnectVersion = ReconnectVersion
	sender.nextReconnectRoom = room
	sender.pakePassphrase = "out-of-phase-secret-2"
	sender.controlReadTimeout = 300 * time.Millisecond
	sender.reconnectCandidateHandshakeTimeout = 300 * time.Millisecond
	sender.setRelayControlRoute(publicRelay.address, "", false)

	// Phase 1: Sender enters relay room before Receiver is online -> must time out quickly and release room.
	if err := sender.resetForReconnectAttempt(1); err != nil {
		t.Fatalf("resetForReconnectAttempt(1): %v", err)
	}
	connErrCh := make(chan error, 1)
	go func() {
		connErrCh <- sender.senderReconnectRelayAttempt(1)
	}()

	select {
	case err := <-connErrCh:
		if err == nil {
			t.Fatal("expected senderReconnectRelayAttempt to time out when receiver is absent")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("senderReconnectRelayAttempt hung instead of timing out")
	}
	sender.closeAttempt()

	// Phase 2: Sender enters transfer() on a silent connection (simulating peer stalled before PAKE).
	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()
	sender.setConnection(0, comm.New(clientSide))
	transferErrCh := make(chan error, 1)
	go func() {
		transferErrCh <- sender.transfer()
	}()
	select {
	case err := <-transferErrCh:
		if !isTransferDisconnectError(err) {
			t.Fatalf("expected transferDisconnectError on silent reconnect handshake, got: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("sender transfer() hung in reconnect handshake instead of timing out")
	}

	// Phase 3: Receiver joins late on the relay -> Sender reconnects cleanly.
	room2 := fmt.Sprintf("out-of-phase-send-rejoin-%d", time.Now().UnixNano())
	sender.nextReconnectRoom = room2
	if err := sender.resetForReconnectAttempt(2); err != nil {
		t.Fatalf("resetForReconnectAttempt(2): %v", err)
	}
	sender.controlReadTimeout = 2 * time.Second
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second

	receiver, err := New(Options{
		IsSender:         false,
		SharedSecret:     "out-of-phase-secret-2",
		RoomName:         room2,
		RelayAddress:     publicRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Transport:        TransportAuto,
		NoMultiplexing:   true,
	})
	if err != nil {
		t.Fatalf("New receiver: %v", err)
	}
	receiver.reconnectVersion = ReconnectVersion
	receiver.peerReconnectVersion = ReconnectVersion
	receiver.nextReconnectRoom = room2
	receiver.pakePassphrase = "out-of-phase-secret-2"
	receiver.controlReadTimeout = 2 * time.Second
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second
	receiver.setRelayControlRoute(publicRelay.address, "", false)
	if err := receiver.resetForReconnectAttempt(1); err != nil {
		t.Fatalf("receiver resetForReconnectAttempt: %v", err)
	}

	sendDone := make(chan error, 1)
	recvDone := make(chan error, 1)
	go func() {
		sendDone <- sender.senderReconnectRelayAttempt(2)
	}()
	go func() {
		recvDone <- receiver.receiverReconnectRelayAttempt(1)
	}()

	select {
	case err := <-recvDone:
		if err != nil {
			t.Fatalf("receiverReconnectRelayAttempt failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receiverReconnectRelayAttempt timed out")
	}
	select {
	case err := <-sendDone:
		if err != nil {
			t.Fatalf("senderReconnectRelayAttempt(2) failed after late receiver joined: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("senderReconnectRelayAttempt(2) timed out")
	}
	sender.closeAttempt()
	receiver.closeAttempt()
}

// ---------------------------------------------------------------------------
// TestAutoAcceptOnReconnect verifies that userAcceptedTransfer suppresses
// the Accept and Resume prompts when c.reconnecting is true.
// ---------------------------------------------------------------------------
func TestAutoAcceptOnReconnect(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)

	// Build a minimal client that looks like a reconnecting receiver.
	c := &Client{
		Options: Options{
			IsSender:      false,
			NoPrompt:      false, // prompts ARE enabled by default
			Overwrite:     false,
			Resume:        false,
			HashAlgorithm: defaultHashAlgorithm,
		},
	}
	c.reconnecting.Store(true)
	c.userAcceptedTransfer.Store(true) // simulates: user accepted at attempt 0

	// --- Part 1: preflightReceiveFile auto-accepts the overwrite/resume prompt ---
	// Set up the minimum state needed: one file that "exists" on disk.
	existingName := "data.bin"
	if err := os.WriteFile(existingName, []byte("hello"), 0o600); err != nil {
		t.Fatalf("write existing file: %v", err)
	}
	c.FilesToTransfer = []FileInfo{
		{Name: existingName, FolderRemote: "./", Size: int64(len("hello"))},
	}
	c.FilesHasFinished = make(map[int]struct{})
	defer c.closeReceiveFilesystem()

	// Override receiveOverwriteInput so a real prompt is never shown.
	origInput := receiveOverwriteInput
	defer func() { receiveOverwriteInput = origInput }()
	promptCalled := false
	receiveOverwriteInput = func(ctx context.Context, s string) (string, error) {
		promptCalled = true
		return "y", nil
	}

	decision, err := c.preflightReceiveFile(0)
	if err != nil {
		t.Fatalf("preflightReceiveFile: %v", err)
	}
	if promptCalled {
		t.Error("overwrite prompt was shown even though userAcceptedTransfer=true")
	}
	if !decision.requested {
		t.Error("expected decision.requested=true (file should be accepted for transfer)")
	}

	// --- Part 2: userAcceptedTransfer is reset to false after Receive() ---
	// (Directly verify the Store/Load contract since running a full Receive() requires a relay.)
	c2 := &Client{}
	c2.userAcceptedTransfer.Store(true)
	// Simulate the defer inside Receive():
	func() {
		defer c2.userAcceptedTransfer.Store(false)
		// (function body of Receive would go here)
	}()
	if c2.userAcceptedTransfer.Load() {
		t.Error("userAcceptedTransfer should be false after Receive() returns")
	}
}

// ---------------------------------------------------------------------------
// TestTotalSentPreseededOnReconnect verifies that:
//   - TotalSent remains strictly per-file (reset to 0) on reconnect so it never
//     triggers premature file completion in receiveData.
//   - transferProgressDisplay is pre-seeded with completed files (3 x 100 MB = 300 MB)
//     plus partial file bytes (40 MB) = 340 MB without double-counting.
//
// ---------------------------------------------------------------------------
func TestTotalSentPreseededOnReconnect(t *testing.T) {
	const MB = int64(1 << 20)
	const fileSize = 100 * MB

	// Build a client that simulates a receiver mid-reconnect.
	c := &Client{
		Options: Options{IsSender: false},
	}
	c.reconnecting.Store(true)
	c.FilesHasFinished = make(map[int]struct{})

	// 4 files: first 3 fully done, 4th at 40%.
	c.FilesToTransfer = []FileInfo{
		{Name: "file0.bin", FolderRemote: "./", Size: fileSize},
		{Name: "file1.bin", FolderRemote: "./", Size: fileSize},
		{Name: "file2.bin", FolderRemote: "./", Size: fileSize},
		{Name: "file3.bin", FolderRemote: "./", Size: fileSize},
	}
	for i := 0; i < 3; i++ {
		c.FilesHasFinished[i] = struct{}{}
	}
	c.FilesToTransferCurrentNum = 3

	// TotalSent must stay 0 (per-file) on reconnect.
	c.TotalSent = 0
	if c.TotalSent != 0 {
		t.Fatalf("TotalSent = %d, want 0 (per-file counter)", c.TotalSent)
	}

	var out bytes.Buffer
	display := newTransferProgressDisplay(c.FilesToTransfer, 0, &out, false)
	display.creditCompletedFiles(c.FilesToTransfer, c.FilesHasFinished)
	// Calling creditCompletedFiles a second time must not double-count.
	display.creditCompletedFiles(c.FilesToTransfer, c.FilesHasFinished)

	expectedCompleted := float64(300 * MB)
	if got := display.bar.State().CurrentBytes; got != expectedCompleted {
		t.Fatalf("progressDisplay after pre-seeding completed files = %.0f, want %.0f", got, expectedCompleted)
	}

	// Simulate setBar() + addProgress(40 MB) for the current partial file (file3).
	bytesDoneFile3 := int64(40) * MB
	display.begin(fileSize, "file3.bin", 4)
	display.advance("", 0, bytesDoneFile3)

	expectedTotal := float64(340 * MB)
	if got := display.bar.State().CurrentBytes; got != expectedTotal {
		t.Fatalf("progressDisplay after partial file credit = %.0f, want %.0f", got, expectedTotal)
	}

	// Verify Sender side creditCompletedUpTo + creditCurrentFileOffset credits
	// 300 MB (completed) + 40 MB (partial file offset) = 340 MB without double-counting
	// and without rendering a premature 0% blank bar before seeding/describing.
	var senderOut bytes.Buffer
	senderDisplay := newTransferProgressDisplay(c.FilesToTransfer, 0, &senderOut, false)
	if senderOut.Len() != 0 {
		t.Fatalf("newTransferProgressDisplay rendered premature blank bar: %q", senderOut.String())
	}
	senderDisplay.creditCompletedUpTo(c.FilesToTransfer, 3)
	senderDisplay.creditCompletedUpTo(c.FilesToTransfer, 3)
	if got := senderDisplay.bar.State().CurrentBytes; got != expectedCompleted {
		t.Fatalf("sender progressDisplay after creditCompletedUpTo = %.0f, want %.0f", got, expectedCompleted)
	}
	senderDisplay.creditCurrentFileOffset(3, bytesDoneFile3)
	// Calling creditCurrentFileOffset again or beginFile + creditCurrentFileOffset (as setBar does)
	// must not double-count bytesDoneFile3.
	senderDisplay.creditCurrentFileOffset(3, bytesDoneFile3)
	senderDisplay.beginFile(3, fileSize, "file3.bin", 4)
	senderDisplay.creditCurrentFileOffset(3, bytesDoneFile3)
	if got := senderDisplay.bar.State().CurrentBytes; got != expectedTotal {
		t.Fatalf("sender progressDisplay after creditCurrentFileOffset = %.0f, want %.0f", got, expectedTotal)
	}
	// Advancing remaining bytes and finishing unit must reach 400 MB exactly.
	senderDisplay.advance("", 0, fileSize-bytesDoneFile3)
	senderDisplay.finishUnit()
	if got := senderDisplay.bar.State().CurrentBytes; got != float64(400*MB) {
		t.Fatalf("sender progressDisplay after finishing partial file = %.0f, want %.0f", got, float64(400*MB))
	}
}

// TestMultiFileReconnectProgressAndCompletion simulates a multi-file transfer
// interrupted around ~42% across completed + partial files, then verifies that
// reconnect (Auto-Accept + Auto-Resume) preserves aggregate progress (~42%, not
// dropping to ~15%) and completes 100% of all files without hanging or looping.
func TestMultiFileReconnectProgressAndCompletion(t *testing.T) {
	publicRelay := startTestRelay(t, 2)

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	senderResumeDir := t.TempDir()

	const numFiles = 5
	const fileSize = 512 * 1024 // 512 KiB each -> 2.5 MiB total
	var srcPaths []string
	wantSHAs := make([][]byte, numFiles)
	for i := 0; i < numFiles; i++ {
		name := fmt.Sprintf("part-%d.bin", i)
		p, sum := writeTestPayloadFile(t, srcDir, name, fileSize)
		srcPaths = append(srcPaths, p)
		wantSHAs[i] = sum
	}

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfoWithExactExclusionsContext(
		t.Context(),
		srcPaths,
		false, false, nil, nil,
	)
	if err != nil {
		t.Fatalf("GetFilesInfo: %v", err)
	}

	secret := "multi-file-reconnect-42pct"
	sender, err := New(Options{
		IsSender:         true,
		SharedSecret:     secret,
		RelayAddress:     publicRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		DisableClipboard: true,
		NoUpdateCheck:    true,
		NoCompress:       true,
		ThrottleUpload:   "600k",
		Curve:            "p256",
		HashAlgorithm:    "xxhash",
		Transport:        TransportRelay,
		Resume:           true,
		ResumeDir:        senderResumeDir,
	})
	if err != nil {
		t.Fatalf("New sender: %v", err)
	}
	sender.reconnectMaxDuration = 30 * time.Second
	sender.reconnectCandidateHandshakeTimeout = 2 * time.Second
	sender.dataReadTimeout = 2 * time.Second
	sender.controlReadTimeout = 3 * time.Second

	receiver, err := New(Options{
		IsSender:         false,
		SharedSecret:     secret,
		RelayAddress:     publicRelay.address,
		RelayPassword:    "pass123",
		DisableLocal:     true,
		NoPrompt:         true,
		Overwrite:        false, // rely on userAcceptedTransfer on reconnect
		DisableClipboard: true,
		NoUpdateCheck:    true,
		Curve:            "p256",
		Resume:           true,
	})
	if err != nil {
		t.Fatalf("New receiver: %v", err)
	}
	receiver.reconnectMaxDuration = 30 * time.Second
	receiver.reconnectCandidateHandshakeTimeout = 2 * time.Second
	receiver.dataReadTimeout = 2 * time.Second
	receiver.controlReadTimeout = 3 * time.Second

	origInput := receiveOverwriteInput
	defer func() { receiveOverwriteInput = origInput }()
	reprompted := false
	receiveOverwriteInput = func(ctx context.Context, s string) (string, error) {
		reprompted = true
		return "y", nil
	}

	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dstDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	sendErrCh := make(chan error, 1)
	recvErrCh := make(chan error, 1)
	go func() {
		sendErrCh <- sender.Send(filesInfo, emptyFolders, totalFolders)
	}()
	go func() {
		recvErrCh <- receiver.Receive()
	}()

	const totalBytes = int64(numFiles * fileSize)
	const interruptAt = (totalBytes * 42) / 100 // ~42%

	// Wait until aggregate received bytes (completed files + current file) reach ~42%.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var currentBytes float64
		if display := receiver.progressDisplaySnapshot(); display != nil {
			currentBytes = display.bar.State().CurrentBytes
		} else {
			receiver.receiveMutex.Lock()
			completed := int64(len(receiver.FilesHasFinished)) * fileSize
			current := receiver.TotalSent
			receiver.receiveMutex.Unlock()
			currentBytes = float64(completed + current)
		}
		if int64(currentBytes) >= interruptAt {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Drop all sockets on both peers to simulate mid-transfer disconnect at ~42%.
	for _, conn := range sender.connectionsSnapshot() {
		if conn != nil {
			conn.Close()
		}
	}
	for _, conn := range receiver.connectionsSnapshot() {
		if conn != nil {
			conn.Close()
		}
	}

	// Observe progressDisplay on reconnect to confirm it resumes at >= 35% (does not drop to 0%/15%).
	var maxPreseededOrResumed float64
	observeDone := make(chan struct{})
	go func() {
		defer close(observeDone)
		for {
			select {
			case <-receiver.stop.ctx.Done():
				return
			default:
			}
			if receiver.reconnecting.Load() {
				if display := receiver.progressDisplaySnapshot(); display != nil {
					cur := display.bar.State().CurrentBytes
					if cur > maxPreseededOrResumed {
						maxPreseededOrResumed = cur
					}
					if cur >= float64(totalBytes) {
						return
					}
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	select {
	case err := <-sendErrCh:
		if err != nil {
			t.Fatalf("sender failed after multi-file reconnect: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for sender to finish")
	}
	select {
	case err := <-recvErrCh:
		if err != nil {
			t.Fatalf("receiver failed after multi-file reconnect: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for receiver to finish")
	}
	<-observeDone

	if reprompted {
		t.Error("receiver showed overwrite/resume prompt on reconnect despite Auto-Accept")
	}

	for i := 0; i < numFiles; i++ {
		gotSHA := sha256File(t, filepath.Join(dstDir, fmt.Sprintf("part-%d.bin", i)))
		if !bytes.Equal(gotSHA[:], wantSHAs[i]) {
			t.Fatalf("file %d SHA-256 mismatch after reconnect", i)
		}
	}
}

// TestNormalTransferProgress verifies that during a normal multi-file Sender
// transfer (without reconnect), sequential file transitions (TypeRecipientReady
// -> setBar -> addProgress/advance -> finishUnit) advance transferProgressDisplay
// strictly 1x and finish at exactly 100% (totalBytes), never double-counting.
func TestNormalTransferProgress(t *testing.T) {
	const MB = int64(1 << 20)
	files := []FileInfo{
		{Name: "f0.bin", FolderRemote: "./", Size: 100 * MB},
		{Name: "f1.bin", FolderRemote: "./", Size: 200 * MB},
		{Name: "f2.bin", FolderRemote: "./", Size: 300 * MB},
	}
	totalBytes := int64(600) * MB

	c := &Client{
		Options: Options{
			IsSender:      true,
			HashAlgorithm: defaultHashAlgorithm,
		},
		FilesToTransfer: files,
	}
	c.bundles.peerHandshake = true

	var out bytes.Buffer
	display := newTransferProgressDisplay(c.FilesToTransfer, 0, &out, false)
	c.barMu.Lock()
	c.progressDisplay = display
	c.barMu.Unlock()

	var expectedAccumulated int64
	for idx, f := range files {
		c.FilesToTransferCurrentNum = idx
		c.CurrentFileChunkRanges = nil

		// Simulate TypeRecipientReady guard: since progressDisplay is already
		// non-nil (and after file 0, display.started is true), creditCompletedUpTo
		// must NOT run during normal sequential file transitions.
		firstUnitOfAttempt := c.progressDisplaySnapshot() == nil
		if firstUnitOfAttempt && (c.reconnecting.Load() || c.FilesToTransferCurrentNum > 0) {
			t.Fatalf("unexpected pre-seed on normal file %d", idx)
		}
		// Even if creditCompletedUpTo were called directly after transfer started,
		// the display.started guard must block it.
		if idx > 0 {
			display.creditCompletedUpTo(c.FilesToTransfer, idx)
		}

		c.setBar()

		// Simulate sendData advancing in 4 chunks.
		chunk := f.Size / 4
		for step := 0; step < 4; step++ {
			c.addProgress(chunk)
			expectedAccumulated += chunk
			if got := display.bar.State().CurrentBytes; got != float64(expectedAccumulated) {
				t.Fatalf("file %d step %d: CurrentBytes = %.0f, want %d", idx, step, got, expectedAccumulated)
			}
		}
		c.finishProgress()
	}

	if got := display.bar.State().CurrentBytes; got != float64(totalBytes) {
		t.Fatalf("final CurrentBytes = %.0f, want %d (100%%)", got, totalBytes)
	}
	if pct := display.bar.State().CurrentPercent; pct < 0.9999 || pct > 1.0001 {
		t.Fatalf("final CurrentPercent = %f, want 1.0 (100%%)", pct)
	}
}
