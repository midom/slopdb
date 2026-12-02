package replication

import (
	"context"
	"errors"
	"fmt"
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

// A restarted async replica does not run Raft at all until a live leader has
// verified a quorum, sealed a prefix and supplied a fresh snapshot. Thus it can
// neither self-elect nor vote from a log that forgot acknowledged entries.
func (n *Node) rejoinLoop(config *raft.Config) {
	defer n.workers.Done()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		default:
		}
		candidates := []string{}
		if n.config.Join != "" {
			candidates = append(candidates, n.config.Join)
		}
		if c := n.currentCertificate(); c != nil {
			for _, p := range c.Body.Peers {
				if p.ID != n.config.ID {
					candidates = append(candidates, p.Control)
				}
			}
		}
		for _, address := range candidates {
			statusCtx, statusCancel := context.WithTimeout(n.ctx, n.config.OperationTimeout)
			var status Status
			err := n.getJSON(statusCtx, address, "/v1/status", &status)
			statusCancel()
			if err == nil && status.Ready && status.Cluster == n.cluster && status.Durability == DurabilityAsync {
				// Bound header/status RPCs by OperationTimeout, but allow full
				// snapshot streaming and LSM restore to run under n.ctx.
				response, e := n.request(n.ctx, address, http.MethodGet, "/v1/snapshot", nil)
				var meta *raft.SnapshotMeta
				if e == nil {
					meta, e = n.installCloneMeta(response.Body)
					_ = response.Body.Close()
				}
				if e == nil {
					directory, e := generation(n.config.Directory)
					if e == nil {
						tree, openErr := storage.NewLSMTree(directory, n.storageOptions())
						e = openErr
						if e == nil {
							tree.SetReplicationHooks(n.hooks())
							n.draining.Store(true)
							old, oldTree := n.dataDirectory, n.database.ReplicationStorage()
							e = n.database.WithReplicaStopped(func() error {
								n.fsmMu.Lock()
								defer n.fsmMu.Unlock()
								return n.database.ReplaceReplicaStorageLocked(tree, directory, func() error { return nil })
							})
							n.draining.Store(false)
							if n.database.ReplicationStorage() == tree {
								n.dataDirectory = directory
								if e == nil {
									cp, ce := readCheckpoint(tree, n.cluster)
									e = ce
									if e == nil {
										n.publishPosition(cp.Index, cp.Term)
										n.appliedTerm.Store(cp.Term)
										n.applied.Store(cp.Index)
										n.clearDurableViews()
										n.captureDurableView(cp.Index, cp.Term, true)
									}
								}
								n.retireTree(oldTree, old)
							} else {
								_ = tree.Close()
							}
						}
					}
					if e == nil {
						// Avoid double snapshot decode on restart: installCloneMeta already
						// adopted the matching SQL generation into n.database.
						clonedCfg := *config
						clonedCfg.NoSnapshotRestoreOnStart = true
						e = n.startRaft(&clonedCfg)
					}
					if e == nil && n.config.Join != "" && meta != nil {
						inConfig := false
						for _, srv := range meta.Configuration.Servers {
							if string(srv.ID) == n.config.ID {
								inConfig = true
								break
							}
						}
						if !inConfig {
							joinCtx, joinCancel := context.WithTimeout(n.ctx, n.config.OperationTimeout)
							peer := Peer{ID: n.config.ID, Address: n.Address(), Control: n.ControlAddress(), Cluster: n.cluster, AutoPromote: n.config.AutoPromote, NonVoting: n.config.NonVoting, LogsOnly: n.config.LogsOnly}
							e = n.postJSON(joinCtx, n.config.Join, "/v1/join", peer, nil)
							joinCancel()
						}
					}
					if e == nil {
						return
					}
					if errors.Is(e, ErrClosed) || n.closing.Load() {
						return
					}
					n.fail(fmt.Errorf("rejoining replica: %w", e))
					return
				}
			}
		}
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
