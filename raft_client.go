package main

import (
	"CSC569lab3/shared"
	"fmt"
	"math/rand"
	"net/rpc"
	"os"
	"strconv"
	"sync"
	"time"
)

const (
	NUM_NODES        = 8
	HEARTBEAT_PERIOD = 50 * time.Millisecond
	POLL_PERIOD      = 20 * time.Millisecond
	ELECTION_MIN_MS  = 150
	ELECTION_MAX_MS  = 300
	// Z: how long a candidate waits to tally votes after broadcasting.
	VOTE_TALLY = 200 * time.Millisecond
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"Follower", "Candidate", "Leader"}[r]
}

// Raft holds all per-node state. One mutex protects everything;
// RPCs are short and never held across network calls.
type Raft struct {
	mu              sync.Mutex
	id              int
	server          *rpc.Client
	currentTerm     int
	votedFor        int // -1 = none
	role            Role
	leaderID        int // -1 = unknown
	lastHeard       time.Time
	electionTimeout time.Duration
	votesReceived   int // valid only while Candidate; reset each election
}

func newElectionTimeout() time.Duration {
	ms := ELECTION_MIN_MS + rand.Intn(ELECTION_MAX_MS-ELECTION_MIN_MS)
	return time.Duration(ms) * time.Millisecond
}

// resetElectionTimer must be called with r.mu held. We re-randomize on
// every reset to avoid lockstep timeouts across the cluster.
func (r *Raft) resetElectionTimer() {
	r.lastHeard = time.Now()
	r.electionTimeout = newElectionTimeout()
}

// send is fire-and-forget. Raft tolerates dropped messages.
func (r *Raft) send(msg shared.RaftMessage) {
	var ack bool
	_ = r.server.Call("Mailboxes.Send", msg, &ack)
}

// pollLoop drains our inbox every POLL_PERIOD and dispatches messages.
func (r *Raft) pollLoop() {
	t := time.NewTicker(POLL_PERIOD)
	defer t.Stop()
	for range t.C {
		var msgs []shared.RaftMessage
		if err := r.server.Call("Mailboxes.Poll", r.id, &msgs); err != nil {
			continue
		}
		for _, m := range msgs {
			r.handle(m)
		}
	}
}

// handle is the single dispatch point for incoming Raft messages.
// The "higher term forces step-down" rule at the top is the most
// important invariant in the whole protocol.
func (r *Raft) handle(m shared.RaftMessage) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if m.Term > r.currentTerm {
		r.currentTerm = m.Term
		r.votedFor = -1
		r.role = Follower
		r.leaderID = -1
	}

	switch m.Type {
	case shared.MsgRequestVote:
		granted := false
		if m.Term >= r.currentTerm && (r.votedFor == -1 || r.votedFor == m.From) {
			r.votedFor = m.From
			r.resetElectionTimer()
			granted = true
		}
		reply := shared.RaftMessage{
			Type:        shared.MsgVoteResponse,
			From:        r.id,
			To:          m.From,
			Term:        r.currentTerm,
			VoteGranted: granted,
		}
		go r.send(reply)
		if granted {
			fmt.Printf("Node %d: granted vote to %d for term %d\n", r.id, m.From, m.Term)
		}

	case shared.MsgVoteResponse:
		if r.role == Candidate && m.Term == r.currentTerm && m.VoteGranted {
			r.votesReceived++
		}

	case shared.MsgAppendEntries:
		success := false
		if m.Term >= r.currentTerm {
			r.role = Follower
			r.leaderID = m.From
			r.resetElectionTimer()
			success = true
		}
		reply := shared.RaftMessage{
			Type:    shared.MsgAppendReply,
			From:    r.id,
			To:      m.From,
			Term:    r.currentTerm,
			Success: success,
		}
		go r.send(reply)

	case shared.MsgAppendReply:
	}
}

// electionTicker watches for election timeouts and starts elections.
func (r *Raft) electionTicker() {
	for {
		time.Sleep(20 * time.Millisecond)

		r.mu.Lock()
		if r.role == Leader {
			r.mu.Unlock()
			continue
		}
		elapsed := time.Since(r.lastHeard)
		timeout := r.electionTimeout
		r.mu.Unlock()

		if elapsed >= timeout {
			r.startElection()
		}
	}
}

func (r *Raft) startElection() {
	r.mu.Lock()
	r.currentTerm++
	r.votedFor = r.id
	r.role = Candidate
	r.votesReceived = 1 // self vote
	r.leaderID = -1
	r.resetElectionTimer()
	term := r.currentTerm
	r.mu.Unlock()

	fmt.Printf("Node %d: starting election for term %d\n", r.id, term)

	// Fan out RequestVote to every other node.
	for peer := 1; peer <= NUM_NODES; peer++ {
		if peer == r.id {
			continue
		}
		msg := shared.RaftMessage{
			Type: shared.MsgRequestVote,
			From: r.id,
			To:   peer,
			Term: term,
		}
		go r.send(msg)
	}

	// Wait Z, then tally.
	time.Sleep(VOTE_TALLY)

	r.mu.Lock()
	defer r.mu.Unlock()

	// If our term has advanced or we got demoted (e.g. saw a higher-term
	// AppendEntries while waiting), the election is moot.
	if r.currentTerm != term || r.role != Candidate {
		return
	}

	majority := NUM_NODES/2 + 1
	if r.votesReceived >= majority {
		r.role = Leader
		r.leaderID = r.id
		fmt.Printf("Node %d: ELECTED LEADER for term %d (%d/%d votes)\n",
			r.id, term, r.votesReceived, NUM_NODES)
		go r.heartbeatLoop(term)
	} else {
		r.role = Follower
		fmt.Printf("Node %d: lost election for term %d (%d/%d votes)\n",
			r.id, term, r.votesReceived, NUM_NODES)
		r.resetElectionTimer()
	}
}

// heartbeatLoop runs only while we are Leader for the given term.
// It exits cleanly the moment we step down.
func (r *Raft) heartbeatLoop(term int) {
	t := time.NewTicker(HEARTBEAT_PERIOD)
	defer t.Stop()
	for range t.C {
		r.mu.Lock()
		if r.role != Leader || r.currentTerm != term {
			r.mu.Unlock()
			return
		}
		r.mu.Unlock()

		for peer := 1; peer <= NUM_NODES; peer++ {
			if peer == r.id {
				continue
			}
			msg := shared.RaftMessage{
				Type: shared.MsgAppendEntries,
				From: r.id,
				To:   peer,
				Term: term,
			}
			go r.send(msg)
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	args := os.Args[1:]
	if len(args) == 0 {
		fmt.Println("Usage: raft_client <id>")
		return
	}
	id, err := strconv.Atoi(args[0])
	if err != nil {
		fmt.Println("Bad id:", err)
		return
	}

	server, err := rpc.DialHTTP("tcp", "localhost:9005")
	if err != nil {
		fmt.Println("Server does not exist:", err)
		return
	}

	r := &Raft{
		id:              id,
		server:          server,
		currentTerm:     0,
		votedFor:        -1,
		role:            Follower,
		leaderID:        -1,
		lastHeard:       time.Now(),
		electionTimeout: newElectionTimeout(),
	}

	fmt.Printf("Node %d: starting as Follower (election timeout %v)\n",
		id, r.electionTimeout)

	go r.pollLoop()
	go r.electionTicker()

	// Periodic status print so the terminal shows what's happening.
	for range time.Tick(1 * time.Second) {
		r.mu.Lock()
		fmt.Printf("Node %d: term=%d role=%s leader=%d votedFor=%d\n",
			r.id, r.currentTerm, r.role, r.leaderID, r.votedFor)
		r.mu.Unlock()
	}
}
