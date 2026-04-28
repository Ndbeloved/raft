package main

import (
	"context"
	"flag"
	"log"

	"github.com/ndbeloved/internals/core"
	"github.com/ndbeloved/internals/peer"
	"github.com/ndbeloved/internals/rpcTransport/grpc"
)

func main() {
	id := flag.String("id", "node1", "The unique identifier of the node")
	flag.Parse()

	//check id exist in defined peers
	idExistInConf := peer.Exist(*id)
	if !idExistInConf {
		log.Fatalf("Error: ID %s doesn't exist in configuration", *id)
	}
	peers := peer.ConfiguredPeers()
	p := peer.FindPeer(*id)

	raftNode, err := core.NewRaftNode(p.Id, peers)
	if err != nil {
		log.Fatalf("Critical Error: %v", err)
	}
	go func() {
		if err := grpc.StartServer(raftNode, p.Address); err != nil {
			log.Fatal(err)
		}
	}()

	go raftNode.Run(context.Background())
	select {}
}
