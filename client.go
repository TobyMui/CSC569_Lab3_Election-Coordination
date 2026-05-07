package main

import (
        "fmt"
        "CSC569lab3/shared"
        "math/rand"
        "net/rpc"
        "os"
        "strconv"
        "sync"
        "time"
)

const (
        MAX_NODES  = 8 //Update as needed
        X_TIME     = 1
        Y_TIME     = 2
        Z_TIME_MAX = 100
        Z_TIME_MIN = 10
        T_FAIL     = 6
)
var (
     self_node shared.Node
     wg = &sync.WaitGroup{}
) 
// Send the current membership table to a neighboring node with the provided ID
func sendMessage(server *rpc.Client, id int, membership shared.Membership) {
    //TODO
    //Send uses Add to add a reqeust to the server
    // Add is called with Requests object
    success := true
        req := shared.Request{ID: id, Table: membership}
        if err := server.Call("Requests.Add", req, &success); err != nil {
                fmt.Println("Error: Requests.Add()", err)
        }
}

// Read incoming messages from other nodes
func readMessages(server *rpc.Client, neighborID int, membership *shared.Membership) error {
    //TODO
    //read uses listen to update client from all pending requests on server
    //Listen needs to be called with Requests object

    var remote shared.Membership
    if err := server.Call("Requests.Listen", neighborID, &remote); err != nil {
        return err
    }

    membership.Combine(&remote)
    return nil
}

func calcTime() float64 {
    //TODO
    // Gets current time
    return float64(time.Now().UnixMicro())
}

// sweepDead marks any node we haven't heard a fresh heartbeat from in T_FAIL
func sweepDead(membership *shared.Membership, selfID int) {
    now := calcTime()
    for nid, n := range membership.Members {
        if nid == selfID {
            continue
        }
        ageSec := (now - n.Time) / 1e6
        if n.Alive && ageSec >= float64(T_FAIL) {
            n.Alive = false
            membership.Members[nid] = n
        }
    }
}


func main() {
        rand.Seed(time.Now().UnixNano())
        Z_TIME := rand.Intn(Z_TIME_MAX-Z_TIME_MIN) + Z_TIME_MIN
 
        // Connect to RPC server
        server, err := rpc.DialHTTP("tcp", "localhost:9005")
        if err != nil {
                fmt.Println("Server does not exist")
                return
        }
 
        args := os.Args[1:]
        if len(args) == 0 {
                fmt.Println("No args given")
                return
        }
        id, err := strconv.Atoi(args[0])
        if err != nil {
                fmt.Println("Found Error", err)
                return
        }
 
        fmt.Println("Node", id, "will fail after", Z_TIME, "seconds")
 
        // Construct self
        self_node = shared.Node{ID: id, Hbcounter: 0, Time: calcTime(), Alive: true}
        var self_node_response shared.Node
 
        // Register self with the server's Membership list
        if err := server.Call("Membership.Add", self_node, &self_node_response); err != nil {
                fmt.Println("Error: Membership.Add()", err)
        } else {
                fmt.Printf("Success: Node created with id= %d\n", id)
        }
 
        neighbors := self_node.InitializeNeighbors(id)
        fmt.Println("Neighbors:", neighbors)
 
        // Local view of the membership table. This is what we gossip.
        membership := shared.NewMembership()
        membership.Add(self_node, &self_node)
 
        // Publish our initial table so neighbors can discover us on their first
        // readMessages tick rather than waiting a full Y_TIME round-trip.
        sendMessage(server, id, *membership)
 
        time.AfterFunc(time.Second*X_TIME, func() { runAfterX(server, membership, id) })
        time.AfterFunc(time.Second*Y_TIME, func() { runAfterY(server, neighbors, membership, id) })
        time.AfterFunc(time.Second*time.Duration(Z_TIME), func() { runAfterZ(server, id) })
 
        wg.Add(1)
        wg.Wait()
}

func runAfterX(server *rpc.Client, membership *shared.Membership, id int) {
    //TODO
    // Quick check if I am dead
    if !self_node.Alive {
        return 
    }

    // Increment heartbeat counter and update time
    self_node.Hbcounter++
    self_node.Time = calcTime()

    membership.Update(self_node, &self_node)

    // Check if any members are dead
    sweepDead(membership, id)


    time.AfterFunc(time.Second*X_TIME, func() { runAfterX(server, membership, id) })
}

// Every Y seconds: push our table to the server and pull from each neighbor.
func runAfterY(server *rpc.Client, neighbors [2]int, membership *shared.Membership, id int) {

        // Am I alive?
        if !self_node.Alive {
                return
        }
        // Send membership to server
        sendMessage(server, id, *membership)

        // Check neighbors for updates and combine with own table
        if err := readMessages(server, neighbors[0], membership); err != nil {
                fmt.Println(err)
        }
        if err := readMessages(server, neighbors[1], membership); err != nil {
                fmt.Println(err)
        }

        printMembership(*membership)
        time.AfterFunc(time.Second*Y_TIME, func() { runAfterY(server, neighbors, membership, id) })
}

// After Z seconds: simulate a crash. Flip Alive on the server's view, then exit.
func runAfterZ(server *rpc.Client, id int) {
        var node shared.Node
        if err := server.Call("Membership.Get", id, &node); err != nil {
                fmt.Println("Error: Membership.Get()", err)
        }
        node.Alive = false
        if err := server.Call("Membership.Update", node, &node); err != nil {
                fmt.Println("Error: Membership.Update()", err)
        }
        self_node.Alive = false
 
        fmt.Printf("NODE %d FAILED\n", id)
        os.Exit(0)
}

func printMembership(m shared.Membership) {
    for _, val := range m.Members {
        status := "is Alive"
        if !val.Alive {
            status = "is Dead"
        }
        fmt.Printf("Node %d has hb %d, time %.1f and %s\n", val.ID, val.Hbcounter, val.Time, status)
    }
    fmt.Println("")
}
