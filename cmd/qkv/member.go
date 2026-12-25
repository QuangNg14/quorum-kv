package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"

	"github.com/QuangNg14/quorum-kv/raft"
	"github.com/QuangNg14/quorum-kv/server"
)

func runMember(args []string) {
	fs := flag.NewFlagSet("member", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:9100", "the leader's -admin address")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "usage: qkv member [-admin URL] list | add ID HOST:PORT | remove ID")
		fs.PrintDefaults()
	}
	fs.Parse(args)
	out, err := member(*admin, fs.Args())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(out)
}

// member runs one membership command and returns what to print. A change
// returns once it has committed.
func member(admin string, args []string) (string, error) {
	switch {
	case len(args) == 1 && args[0] == "list":
		return call(http.MethodGet, admin+"/members", nil)
	case len(args) == 3 && args[0] == "add":
		id, err := strconv.Atoi(args[1])
		if err != nil {
			return "", fmt.Errorf("bad ID %q", args[1])
		}
		_, err = call(http.MethodPost, admin+"/members", raft.Member{ID: id, Addr: args[2]})
		return fmt.Sprintf("node %d is a member", id), err
	case len(args) == 2 && args[0] == "remove":
		_, err := call(http.MethodDelete, admin+"/members/"+args[1], nil)
		return fmt.Sprintf("node %s is no longer a member; its ID cannot be used again", args[1]), err
	}
	return "", errors.New("want list, add ID HOST:PORT, or remove ID")
}

// callError is an answer other than 200.
type callError struct {
	code int
	msg  string
}

func (e *callError) Error() string { return e.msg }

func call(method, url string, body any) (string, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req) // the server bounds how long a change may take
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err = io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode == http.StatusOK {
		return string(bytes.TrimSpace(b)), nil
	}
	var r server.Response
	if json.Unmarshal(b, &r) != nil {
		r.Error = fmt.Sprintf("%s: %s", resp.Status, bytes.TrimSpace(b))
	}
	if r.Leader != 0 {
		r.Error += fmt.Sprintf("; the leader is node %d", r.Leader)
	}
	return "", &callError{resp.StatusCode, r.Error}
}
