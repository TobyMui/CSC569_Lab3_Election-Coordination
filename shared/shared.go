package shared

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

func init() {
    rand.Seed(time.Now().UnixNano())
}

const (
    MAX_NODES = 8
)

// Node struct represents a computing node.
type Node struct {
    ID        int
    Hbcounter int
    Time      float64
    Alive     bool
}

// Generate random crash time from 10-60 seconds
func (n Node) CrashTime() int {
    max := 60
    min := 10
    return rand.Intn(max-min) + min
}

func (n Node) InitializeNeighbors(id int) [2]int {
    neighbor1 := RandInt()
    for neighbor1 == id {
        neighbor1 = RandInt()
    }
    neighbor2 := RandInt()
    for neighbor1 == neighbor2 || neighbor2 == id {
        neighbor2 = RandInt()
    }
    return [2]int{neighbor1, neighbor2}
}

func RandInt() int {
    return rand.Intn(MAX_NODES-1+1) + 1
}

/*---------------*/

// Membership struct represents participanting nodes
type Membership struct {
    Members map[int]Node
}

// Returns a new instance of a Membership (pointer).
func NewMembership() *Membership {
    return &Membership{
        Members: make(map[int]Node),
    }
}

// Adds a node to the membership list.
func (m *Membership) Add(payload Node, reply *Node) error {
    // If the map is nil, then initialize it
    if m.Members == nil {
        m.Members = make(map[int]Node)
    }

    // Add new member to the map, and set reply to the new member
    m.Members[payload.ID] = payload
    *reply = payload
    return nil
}

// Updates a node in the membership list.
func (m *Membership) Update(payload Node, reply *Node) error {
    //TODO
    m.Members[payload.ID] = payload
    *reply = payload
    return nil 
}

func (m *Membership) Get(payload int, reply *Node) error {
    val, exists := m.Members[payload]
    if !exists {
        return errors.New("Node " + fmt.Sprintf("%d", payload) + " does not exist in members")
    }
    *reply = val
    return nil
}

/*---------------*/

// Request struct represents a new message request to a client
type Request struct {
    ID    int
    Table Membership
}

// Requests struct represents pending message requests
type Requests struct {
    Pending map[int]Request
}

// Returns a new instance of a Membership (pointer).
func NewRequests() *Requests {
    //TODO
    return &Requests{
        Pending: make(map[int]Request),
    }
}

// Adds a new message request to the pending list.
func (req *Requests) Add(payload Request, reply *bool) error {
    if req.Pending == nil {
        req.Pending = make(map[int]Request)
    }
    req.Pending[payload.ID] = payload
    *reply = true
    return nil
}

// Listens to communication from neighboring nodes.
func (req *Requests) Listen(ID int, reply *Membership) error {
    if reply.Members == nil {
        reply.Members = make(map[int]Node)
    }
    request, exists := req.Pending[ID]
    if !exists {
        return nil
    }
    for id, node := range request.Table.Members {
        reply.Members[id] = node
    }
    return nil
}

// Combine merges another Membership into m using max-heartbeat semantics.
// This is meant to be called client-side after Listen returns a neighbor's
// table, so each node keeps its own local view and doesn't lose state.
func (m *Membership) Combine(other *Membership) {
    if m.Members == nil {
        m.Members = make(map[int]Node)
    }
    if other == nil {
        return
    }
    now := float64(time.Now().UnixMicro())
    for id, no := range other.Members {
        np, exists := m.Members[id]
        if !exists {
            no.Time = now
            m.Members[id] = no
            continue
        }
        if no.Hbcounter > np.Hbcounter {
            np.Hbcounter = no.Hbcounter
            np.Alive = true
            np.Time = now
            m.Members[id] = np
        }
    }
}



// =======================================================================
// Raft Stuff
// =======================================================================

type RaftMsgType int

const (
    MsgRequestVote RaftMsgType = 1 
    MsgVoteResponse RaftMsgType = 2
    MsgAppendEntries RaftMsgType = 3
    MsgAppendReply RaftMsgType = 4
)

// Struct for raft messages
type RaftMessage struct {
    Type RaftMsgType // Type of message
    From int         // ID of the node sending the message
    To int           // ID of the node receiving the message 
    Term int         // sender's current term    
    VoteGranted bool // for vote responses
    Success bool     // for append entries
}

// Message queue for Raft nodes
// Each node ID maps to a slice of message waiting for the node. 
type Mailboxes struct {
    mu sync.Mutex               // protects from race conditions
    Inbox map[int][]RaftMessage // node ID -> pending message for that node
}


// Creates mailboxes for Raft nodes. 
func NewMailboxes() *Mailboxes {
    return &Mailboxes{ Inbox: make(map[int][]RaftMessage)}
}

// Send adds a Raft message to the receiving node's mailbox. 
func (m *Mailboxes) Send(msg RaftMessage, ack *bool) error {
    m.mu.Lock()
    defer m.mu.Unlock()
    if m.Inbox == nil {
        m.Inbox = make(map[int][]RaftMessage)
    }
    m.Inbox[msg.To] = append(m.Inbox[msg.To], msg)
    *ack = true
    return nil
}

// Poll returns all pending messages for the given node ID
func (m *Mailboxes) Poll(id int, reply *[]RaftMessage) error {
    m.mu.Lock()
    defer m.mu.Unlock()
    msgs := m.Inbox[id]
    delete(m.Inbox, id)
    *reply = msgs
    return nil
}