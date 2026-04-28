package interfacecore

import rpctransport "github.com/ndbeloved/internals/rpcTransport"

type Node interface {
	GetChan() chan rpctransport.RPC
}
