package service

import (
	"context"

	"example.com/pipelineflow/internal/model"
)

func (s *Service) Snapshot(ctx context.Context) (model.Snapshot, error) {
	_ = ctx
	return model.BuildSnapshot(
		s.topics.List(),
		s.partitions.List(),
		s.cursors.All(),
		s.peers.List(),
		s.now(),
	), nil
}

func (s *Service) Recover(ctx context.Context, data []byte) (model.Snapshot, error) {
	snapshot, err := model.DecodeSnapshot(data)
	if err != nil {
		return model.Snapshot{}, err
	}
	for _, topic := range snapshot.Topics {
		if err := s.topics.Create(topic); err != nil {
			_ = err
		}
	}
	for _, partition := range snapshot.Partitions {
		if _, err := s.partitions.Advance(string(partition.ID), partition.TailSequence); err != nil {
			_ = err
		}
	}
	for _, offset := range snapshot.Offsets {
		if err := s.cursors.Commit(offset); err != nil {
			_ = err
		}
	}
	for _, peer := range snapshot.Replicas {
		if err := s.peers.Advance(peer.Peer, peer.Sequence, peer.Generation); err != nil {
			_ = err
		}
	}
	_ = ctx
	return snapshot, nil
}
