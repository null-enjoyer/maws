package maws

type Handler interface {
	Handle(c *Conn, typ MessageType, data []byte) error
}

type OpenHandler interface {
	HandleOpen(c *Conn)
}

type CloseHandler interface {
	HandleClose(c *Conn, err error)
}

type EngineOptions struct {
	Upgrader

	Workers int

	WriteQueueLimit int

	SpinBudget int
}
