package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/hashicorp/raft"
	"slopdb/storage"
)

func (n *Node) raftNode() *raft.Raft { return n.raftPointer.Load() }
func (n *Node) startRaft(config *raft.Config) error {
	runtime, err := raft.NewRaft(config, n, n.store, n.store, n.snapshots, n.raftTransport())
	if err != nil {
		return err
	}
	n.workMu.Lock()
	if n.closing.Load() {
		n.workMu.Unlock()
		_ = runtime.Shutdown().Error()
		return ErrClosed
	}
	n.raft = runtime
	n.raftPointer.Store(runtime)
	n.recovering.Store(false)
	n.workers.Add(2)
	if n.async() {
		n.workers.Add(1)
	}
	n.workMu.Unlock()
	go func() { defer n.workers.Done(); <-n.ctx.Done(); _ = runtime.Shutdown().Error() }()
	go n.monitor()
	if n.async() {
		go n.durabilityLoop()
	}
	return nil
}
func (n *Node) takeStableSnapshot(ctx context.Context) error {
	if n.async() {
		return n.flushDurable(ctx, true)
	}
	return n.wait(ctx, n.raftNode().Snapshot())
}

func (n *Node) rejoinCandidates() []string {
	var candidates []string
	if n.config.Join != "" {
		candidates = append(candidates, n.config.Join)
	}
	if c := n.currentCertificate(); c != nil {
		for _, peer := range c.Body.Peers {
			if peer.ID != n.config.ID && peer.Control != n.config.Join {
				candidates = append(candidates, peer.Control)
			}
		}
	}
	return candidates
}

// A restarted async replica does not run Raft until a live leader supplies a
// verified snapshot. A failed peer or incomplete transfer leaves it recovering.
func (n *Node) rejoinLoop(config *raft.Config) {
	defer n.workers.Done()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for n.ctx.Err() == nil {
		for _, address := range n.rejoinCandidates() {
			ctx, cancel := context.WithTimeout(n.ctx, n.config.OperationTimeout)
			var status Status
			err := n.getJSON(ctx, address, "/v1/status", &status)
			cancel()
			if err != nil || !status.Ready || status.Cluster != n.cluster || status.Durability != DurabilityAsync {
				continue
			}

			response, err := n.request(n.ctx, address, http.MethodGet, "/v1/snapshot", nil)
			if err != nil {
				continue
			}
			stream := &rejoinSnapshotStream{Reader: response.Body}
			meta, err := n.installCloneMeta(stream)
			_ = response.Body.Close()
			if err != nil && (stream.interrupted || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
				continue
			}
			if err == nil {
				err = n.adoptRejoinGeneration()
			}
			if err == nil {
				// installCloneMeta already installed the matching native generation.
				cloned := *config
				cloned.NoSnapshotRestoreOnStart = true
				err = n.startRaft(&cloned)
			}
			if err != nil {
				if n.ctx.Err() == nil && !errors.Is(err, ErrClosed) {
					n.fail(fmt.Errorf("rejoining replica: %w", err))
				}
				return
			}

			for _, server := range meta.Configuration.Servers {
				if string(server.ID) == n.config.ID {
					return
				}
			}
			if n.config.Join != "" {
				n.retryRejoinRegistration(address, ticker.C)
			}
			return
		}
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Track transport errors separately from storage and snapshot validation errors.
type rejoinSnapshotStream struct {
	io.Reader
	interrupted bool
}

func (s *rejoinSnapshotStream) Read(p []byte) (int, error) {
	n, err := s.Reader.Read(p)
	if err != nil && err != io.EOF {
		s.interrupted = true
	}
	return n, err
}

func (n *Node) adoptRejoinGeneration() error {
	directory, err := generation(n.config.Directory)
	if err != nil {
		return err
	}
	tree, err := storage.NewLSMTree(directory, n.storageOptions())
	if err != nil {
		return err
	}
	cp, err := readCheckpoint(tree, n.cluster)
	if err != nil {
		return errors.Join(err, tree.Close())
	}

	tree.SetReplicationHooks(n.hooks())
	old, oldTree := n.dataDirectory, n.database.ReplicationStorage()
	n.draining.Store(true)
	defer n.draining.Store(false)
	err = n.database.WithReplicaStopped(func() error {
		n.fsmMu.Lock()
		defer n.fsmMu.Unlock()
		if err := n.database.ReplaceReplicaStorageLocked(tree, directory, func() error { return nil }); err != nil {
			return err
		}
		n.publishPosition(cp.Index, cp.Term)
		n.appliedTerm.Store(cp.Term)
		n.applied.Store(cp.Index)
		n.clearDurableViews()
		n.captureDurableView(cp.Index, cp.Term, true)
		return nil
	})
	if n.database.ReplicationStorage() != tree {
		return errors.Join(err, tree.Close())
	}
	n.dataDirectory = directory
	n.retireTree(oldTree, old)
	return err
}

// Once Raft starts, retry membership separately so a transient join failure
// cannot replace the live runtime. A different leader may accept a later try.
func (n *Node) retryRejoinRegistration(source string, retry <-chan time.Time) {
	peer := Peer{ID: n.config.ID, Address: n.Address(), Control: n.ControlAddress(), Cluster: n.cluster, AutoPromote: n.config.AutoPromote, NonVoting: n.config.NonVoting, LogsOnly: n.config.LogsOnly}
	for n.ctx.Err() == nil {
		candidates := append([]string{source}, n.rejoinCandidates()...)
		for _, address := range candidates {
			ctx, cancel := context.WithTimeout(n.ctx, n.config.OperationTimeout)
			err := n.postJSON(ctx, address, "/v1/join", peer, nil)
			cancel()
			if err == nil {
				return
			}
		}
		select {
		case <-n.ctx.Done():
			return
		case <-retry:
		}
	}
}
