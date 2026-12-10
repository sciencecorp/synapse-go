package synapse

import (
	"errors"

	"google.golang.org/protobuf/proto"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

// Node is one node of a signal chain: a source, a processing step or a sink.
// Create one with the constructor for its type, then add it to a Config.
type Node struct {
	config *pb.NodeConfig
}

// ID is the node's id within its Config, or 0 before it has been added to one.
func (n *Node) ID() uint32 { return n.config.GetId() }

// Type is the node's type.
func (n *Node) Type() pb.NodeType { return n.config.GetType() }

// Proto returns a copy of the node's configuration message.
func (n *Node) Proto() *pb.NodeConfig {
	return proto.Clone(n.config).(*pb.NodeConfig)
}

// NodeFromProto wraps a copy of a node configuration message, keeping its id.
func NodeFromProto(config *pb.NodeConfig) *Node {
	return &Node{config: proto.Clone(config).(*pb.NodeConfig)}
}

func NewBroadbandSource(config *pb.BroadbandSourceConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kBroadbandSource,
		Config: &pb.NodeConfig_BroadbandSource{BroadbandSource: config},
	}}
}

func NewElectricalStimulation(config *pb.ElectricalStimulationConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kElectricalStimulation,
		Config: &pb.NodeConfig_ElectricalStimulation{ElectricalStimulation: config},
	}}
}

func NewOpticalStimulation(config *pb.OpticalStimulationConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kOpticalStimulation,
		Config: &pb.NodeConfig_OpticalStimulation{OpticalStimulation: config},
	}}
}

func NewSpikeDetector(config *pb.SpikeDetectorConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kSpikeDetector,
		Config: &pb.NodeConfig_SpikeDetector{SpikeDetector: config},
	}}
}

func NewSpikeSource(config *pb.SpikeSourceConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kSpikeSource,
		Config: &pb.NodeConfig_SpikeSource{SpikeSource: config},
	}}
}

func NewSpectralFilter(config *pb.SpectralFilterConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kSpectralFilter,
		Config: &pb.NodeConfig_SpectralFilter{SpectralFilter: config},
	}}
}

func NewDiskWriter(config *pb.DiskWriterConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kDiskWriter,
		Config: &pb.NodeConfig_DiskWriter{DiskWriter: config},
	}}
}

func NewSpikeBinner(config *pb.SpikeBinnerConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kSpikeBinner,
		Config: &pb.NodeConfig_SpikeBinner{SpikeBinner: config},
	}}
}

func NewApplication(config *pb.ApplicationNodeConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kApplication,
		Config: &pb.NodeConfig_Application{Application: config},
	}}
}

func NewCamera(config *pb.CameraConfig) *Node {
	return &Node{&pb.NodeConfig{
		Type:   pb.NodeType_kCamera,
		Config: &pb.NodeConfig_Camera{Camera: config},
	}}
}

// Config is a signal chain: nodes and the connections between them. The zero
// value is an empty configuration.
type Config struct {
	nodes       []*Node
	connections []*pb.NodeConnection
}

// Add appends nodes, giving each the next free id.
func (c *Config) Add(nodes ...*Node) error {
	for _, node := range nodes {
		var next uint32 = 1
		for _, existing := range c.nodes {
			if existing.ID() >= next {
				next = existing.ID() + 1
			}
		}
		if err := c.AddWithID(node, next); err != nil {
			return err
		}
	}
	return nil
}

// AddWithID appends a node under a chosen id, which must be unused and not 0.
func (c *Config) AddWithID(node *Node, id uint32) error {
	if node.ID() != 0 {
		return errors.New("synapse: node already belongs to a configuration")
	}
	if id == 0 {
		return errors.New("synapse: node id must not be 0")
	}
	if c.Node(id) != nil {
		return errors.New("synapse: node id must be unique")
	}
	node.config.Id = id
	c.nodes = append(c.nodes, node)
	return nil
}

// Connect sends the output of src to dst. Both must already be in c.
func (c *Config) Connect(src, dst *Node) error {
	if c.Node(src.ID()) != src || c.Node(dst.ID()) != dst {
		return errors.New("synapse: source and destination nodes must be added to the configuration first")
	}
	c.connections = append(c.connections, &pb.NodeConnection{SrcNodeId: src.ID(), DstNodeId: dst.ID()})
	return nil
}

// Node returns the node with the given id, or nil.
func (c *Config) Node(id uint32) *Node {
	if id == 0 {
		return nil
	}
	for _, node := range c.nodes {
		if node.ID() == id {
			return node
		}
	}
	return nil
}

// Nodes returns the nodes in the order they were added.
func (c *Config) Nodes() []*Node { return append([]*Node(nil), c.nodes...) }

// Proto returns the configuration as the message Device.Configure sends.
func (c *Config) Proto() *pb.DeviceConfiguration {
	out := &pb.DeviceConfiguration{}
	for _, node := range c.nodes {
		out.Nodes = append(out.Nodes, node.Proto())
	}
	for _, connection := range c.connections {
		out.Connections = append(out.Connections, proto.Clone(connection).(*pb.NodeConnection))
	}
	return out
}

// ConfigFromProto builds a Config from a configuration message, such as
// DeviceInfo.configuration. Nodes without an id are given one. It fails if two
// nodes share an id or a connection names a node that is not there.
func ConfigFromProto(config *pb.DeviceConfiguration) (*Config, error) {
	c := &Config{}
	var next uint32 = 1
	for _, nodeConfig := range config.GetNodes() {
		if id := nodeConfig.GetId(); id >= next {
			next = id + 1
		}
	}
	for _, nodeConfig := range config.GetNodes() {
		node := NodeFromProto(nodeConfig)
		if node.ID() == 0 {
			node.config.Id = next
			next++
		} else if c.Node(node.ID()) != nil {
			return nil, errors.New("synapse: node id must be unique")
		}
		c.nodes = append(c.nodes, node)
	}
	for _, connection := range config.GetConnections() {
		src, dst := c.Node(connection.GetSrcNodeId()), c.Node(connection.GetDstNodeId())
		if src == nil || dst == nil {
			return nil, errors.New("synapse: connection refers to a node that is not in the configuration")
		}
		if err := c.Connect(src, dst); err != nil {
			return nil, err
		}
	}
	return c, nil
}
