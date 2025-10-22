package asg3

import (
	//"fmt"
	"log"
	"sync"
)

// The main participant of the distributed snapshot protocol.
// nodes exchange token messages and marker messages among each other.
// Token messages represent the transfer of tokens from one node to another.
// Marker messages represent the progress of the snapshot process. The bulk of
// the distributed protocol is implemented in `HandlePacket` and `StartSnapshot`.

type Node struct {
	sim           *ChandyLamportSim
	id            string
	tokens        int
	outboundLinks map[string]*Link // key = link.dest
	inboundLinks  map[string]*Link // key = link.src

	// TODO: add more fields here (what does each node need to keep track of?)
	// markersReceived       map[int]int
	// snapshotRunning       map[int]bool
	// recordedState         map[int]int
	// recordedMsgsOnChannel map[int]map[string][]MsgSnapshot
	// startChannelRecording map[int]map[string]bool
	// firstMarkerSRC        map[int]string

	snapshotsRunning         map[int]*GlobalSnapshot
	snapshotsRunningMutex            sync.RWMutex

	snapsCompleted   map[int]*GlobalSnapshot
	snapsCompletedMutex            sync.RWMutex

	markersReceived  map[int]map[string]bool

	//mutex sync.RWMutex
}

// A unidirectional communication channel between two nodes
// Each link contains an event queue (as opposed to a packet queue)
type Link struct {
	src      string
	dest     string
	msgQueue *Queue
}

func CreateNode(id string, tokens int, sim *ChandyLamportSim) *Node {
	return &Node{
		sim:           sim,
		id:            id,
		tokens:        tokens,
		outboundLinks: make(map[string]*Link),
		inboundLinks:  make(map[string]*Link),
		// TODO: You may need to modify this if you make modifications above
		// markersReceived:       make(map[int]int),
		// snapshotRunning:       make(map[int]bool),
		// recordedState:         make(map[int]int),
		// recordedMsgsOnChannel: make(map[int]map[string][]MsgSnapshot),
		// startChannelRecording: make(map[int]map[string]bool),
		// firstMarkerSRC:        make(map[int]string),

		snapshotsRunning: make(map[int]*GlobalSnapshot),
		snapsCompleted:   make(map[int]*GlobalSnapshot),
		markersReceived:  make(map[int]map[string]bool),

		snapshotsRunningMutex: sync.RWMutex{},
		snapsCompletedMutex: sync.RWMutex{},

		//mutex: sync.RWMutex{},
	}
}

// Add a unidirectional link to the destination node
func (node *Node) AddOutboundLink(dest *Node) {
	if node == dest {
		return
	}
	l := Link{node.id, dest.id, NewQueue()}
	node.outboundLinks[dest.id] = &l
	dest.inboundLinks[node.id] = &l
}

// Send a message on all of the node's outbound links
func (node *Node) SendToNeighbors(message Message) {
	for _, nodeId := range getSortedKeys(node.outboundLinks) {
		link := node.outboundLinks[nodeId]
		node.sim.logger.RecordEvent(
			node,
			SentMsgRecord{node.id, link.dest, message})
		link.msgQueue.Push(SendMsgEvent{
			node.id,
			link.dest,
			message,
			node.sim.GetReceiveTime()})
	}
}

// Send a number of tokens to a neighbor attached to this node
func (node *Node) SendTokens(numTokens int, dest string) {
	if node.tokens < numTokens {
		log.Fatalf("node %v attempted to send %v tokens when it only has %v\n",
			node.id, numTokens, node.tokens)
	}
	message := Message{isMarker: false, data: numTokens}
	node.sim.logger.RecordEvent(node, SentMsgRecord{node.id, dest, message})
	// Update local state before sending the tokens
	node.tokens -= numTokens
	link, ok := node.outboundLinks[dest]
	if !ok {
		log.Fatalf("Unknown dest ID %v from node %v\n", dest, node.id)
	}

	link.msgQueue.Push(SendMsgEvent{
		node.id,
		dest,
		message,
		node.sim.GetReceiveTime()})
}

func (node *Node) HandlePacket(src string, message Message) {
	// TODO: Write this method

	// if we recieve a marker
	if message.isMarker {

		snapshotID := message.data

		node.snapshotsRunningMutex.RLock()
		_, exist := node.snapshotsRunning[snapshotID]
		node.snapshotsRunningMutex.RUnlock()
		//if the first recieved marker
		if !exist {
			node.StartSnapshot(snapshotID)
		}
		node.markersReceived[snapshotID][src] = true

		//if the node recieved markers from all other nodes

		if len(node.markersReceived[snapshotID]) == len(node.inboundLinks) {

			node.snapshotsRunningMutex.RLock()
			snapshot, exist := node.snapshotsRunning[snapshotID]
			node.snapshotsRunningMutex.RUnlock()

			if exist {
				node.snapsCompletedMutex.Lock()
				node.snapsCompleted[snapshotID] = snapshot
				node.snapsCompletedMutex.Unlock()
				node.sim.NotifyCompletedSnapshot(node.id, snapshotID)
			}

		}

	} else if !message.isMarker {
		//if we recieve messages(tokens)
		node.tokens += message.data

		for _, snapshot := range node.snapshotsRunning {
			_, exist := node.markersReceived[snapshot.id][src]
			if !exist {
				snapshot.messages = append(snapshot.messages, &MsgSnapshot{src, node.id, message})
			}
		}

	} else {
		log.Fatal("Unknown message type for message ", message)
	}

}

func (node *Node) StartSnapshot(snapshotId int) {

	// ToDo: Write this method

	//create a map for tokens in each node
	nodeTokens := make(map[string]int)
	nodeTokens[node.id] = node.tokens

	snapshot := GlobalSnapshot{snapshotId, nodeTokens, make([]*MsgSnapshot, 0)}

	// node.mutex.RLock()
	// _, exists := node.snapshotsRunning[snapshotId]
	// node.mutex.RUnlock()
	// if !exists {
	// 	node.mutex.Lock()
	// 	node.snapshotsRunning[snapshotId] = &snapshot
	// 	node.mutex.Unlock()

	// }

	// Lock for checking and storing snapshot atomically
	node.snapshotsRunningMutex.Lock()
	if _, exists := node.snapshotsRunning[snapshotId]; !exists {
		node.snapshotsRunning[snapshotId] = &snapshot
	}
	node.snapshotsRunningMutex.Unlock()

	

	node.markersReceived[snapshotId] = make(map[string]bool)
	// send markers to all outputchannels
	markerMsg := Message{isMarker: true, data: snapshotId}
	node.SendToNeighbors(markerMsg)

}
