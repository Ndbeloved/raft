package peer

import "slices"

type Peer struct {
	Id      string
	Address string
}

func Exist(peerId string) bool {
	peers := ConfiguredPeers()
	exists := slices.ContainsFunc(peers, func(t Peer) bool {
		return t.Id == peerId
	})
	return exists
}

func ConfiguredPeers() []Peer {
	return []Peer{
		{Id: "node1", Address: "localhost:5001"},
		{Id: "node2", Address: "localhost:5002"},
		{Id: "node3", Address: "localhost:5003"},
	}
}

func FindPeer(peerId string) Peer {
	peers := ConfiguredPeers()

	for _, p := range peers {
		if p.Id == peerId {
			return p
		}
	}
	return Peer{}
}
