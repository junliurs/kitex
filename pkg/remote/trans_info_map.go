package remote

// ProxylessBuild reports whether this Kitex supports the native header path.
// Deprecated: use Headers(msg).SharedFields() to inspect a message.
const ProxylessBuild = true

// TransInfo contains transport information.
type TransInfo interface {
	TransStrInfo() map[string]string
	TransIntInfo() map[uint16]string
	PutTransIntInfo(map[uint16]string)
	PutTransStrInfo(kvInfo map[string]string)
	Recycle()
}

func newTransInfo() interface{} {
	return &transInfo{}
}
