package main

import (
	"log"

	"github.com/ndbeloved/internals/core"
	"github.com/ndbeloved/internals/peer"
	"github.com/ndbeloved/internals/storage"
)

func main() {
	peers := []peer.Peer{
		peer.Peer{Id: "node1", Address: "192.0.0.1:01"},
	}
	storage, err := storage.NewStorage("raft.db")
	if err != nil {
		log.Fatal(err)
	}

	raftNode := core.NewRaftNode("node1", peers)
}
