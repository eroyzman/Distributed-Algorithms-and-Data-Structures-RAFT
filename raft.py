import json
import random
import threading
import time
import urllib.request
import urllib.error
import urllib.parse
from http.server import HTTPServer, BaseHTTPRequestHandler
import sys

class RaftNode:
    def __init__(self, port, peer_addresses):
        self.port = port
        self.address = f'http://0.0.0.0:{port}'  # Listen on all interfaces
        self.peers = peer_addresses
        self.all_nodes = [self.address] + self.peers
        
        self.state = 'follower'
        self.term = 0
        self.voted_for = None
        self.log = []  # log entries start at index 1
        self.commit_index = 0
        self.last_applied = 0
        
        self.next_index = {}
        self.match_index = {}
        
        self.heartbeat_timeout = 0.05  # seconds
        self.last_heartbeat = time.time()
        self.last_received = time.time()
        self.election_timeout = self.random_election_timeout()
        self.votes = 0
        
        # HTTP server
        self.handler_class = self.make_request_handler()
        self.server = HTTPServer(('0.0.0.0', port), self.handler_class)  # Bind to 0.0.0.0
        self.server_thread = threading.Thread(target=self.server.serve_forever)
        self.server_thread.daemon = True
        self.server_thread.start()
        
        # Run loop
        self.run_thread = threading.Thread(target=self.run)
        self.run_thread.daemon = True
        self.run_thread.start()

    def make_request_handler(self):
        node = self
        
        class RaftRequestHandler(BaseHTTPRequestHandler):
            def __init__(self, *args, **kwargs):
                self.node = node
                super().__init__(*args, **kwargs)
            
            def do_GET(self):
                if self.path == '/status':
                    data = {
                        'state': self.node.state,
                        'term': self.node.term,
                        'voted_for': self.node.voted_for,
                        'log': self.node.log,
                        'commit_index': self.node.commit_index
                    }
                    self.send_response(200)
                    self.send_header('Content-type', 'application/json')
                    self.end_headers()
                    self.wfile.write(json.dumps(data).encode())
                else:
                    self.send_error(404)
            
            def do_POST(self):
                content_length = int(self.headers['Content-Length'])
                post_data = self.rfile.read(content_length).decode()
                
                if self.path == '/command':
                    if self.node.state != 'leader':
                        self.send_response(403)
                        self.end_headers()
                        self.wfile.write(b'Not a leader')
                        return
                    command = post_data
                    self.node.log.append({'term': self.node.term, 'command': command})
                    self.node.send_heartbeats()  # Replicate immediately
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b'OK')
                elif self.path == '/request_vote':
                    args = json.loads(post_data)
                    reply = self.node.handle_request_vote(
                        args['term'],
                        args['candidate_id'],
                        args['last_log_index'],
                        args['last_log_term']
                    )
                    self.send_response(200)
                    self.send_header('Content-type', 'application/json')
                    self.end_headers()
                    self.wfile.write(json.dumps(reply).encode())
                elif self.path == '/append_entries':
                    args = json.loads(post_data)
                    reply = self.node.handle_append_entries(
                        args['term'],
                        args['leader_id'],
                        args['prev_log_index'],
                        args['prev_log_term'],
                        args['entries'],
                        args['leader_commit']
                    )
                    self.send_response(200)
                    self.send_header('Content-type', 'application/json')
                    self.end_headers()
                    self.wfile.write(json.dumps(reply).encode())
                else:
                    self.send_error(404)
            
            def log_request(self, *args, **kwargs):
                pass  # Silence logs
        
        return RaftRequestHandler

    def random_election_timeout(self):
        return random.uniform(0.15, 0.3)

    def reset_timeout(self):
        self.election_timeout = self.random_election_timeout()
        self.last_received = time.time()

    def get_last_log_index(self):
        return len(self.log)

    def get_log_term(self, index):
        if index == 0:
            return 0
        if 1 <= index <= len(self.log):
            return self.log[index - 1]['term']
        return None

    def run(self):
        while True:
            if self.state == 'leader':
                if time.time() > self.last_heartbeat + self.heartbeat_timeout:
                    self.send_heartbeats()
                    self.last_heartbeat = time.time()
            else:
                if time.time() > self.last_received + self.election_timeout:
                    self.start_election()
            time.sleep(0.001)

    def start_election(self):
        self.term += 1
        self.state = 'candidate'
        self.voted_for = self.address
        self.votes = 1
        self.reset_timeout()
        
        for peer in self.peers:
            threading.Thread(target=self.send_request_vote, args=(peer,)).start()

    def send_request_vote(self, peer):
        args = {
            'term': self.term,
            'candidate_id': self.address,
            'last_log_index': self.get_last_log_index(),
            'last_log_term': self.get_log_term(self.get_last_log_index())
        }
        data = json.dumps(args).encode()
        req = urllib.request.Request(peer + '/request_vote', data=data, method='POST')
        try:
            with urllib.request.urlopen(req, timeout=0.1) as response:
                reply = json.loads(response.read().decode())
                self.handle_vote_reply(reply)
        except:
            pass

    def handle_vote_reply(self, reply):
        if reply['term'] > self.term:
            self.term = reply['term']
            self.state = 'follower'
            self.voted_for = None
            self.reset_timeout()
            return
        if self.state == 'candidate' and reply['vote_granted']:
            self.votes += 1
            if self.votes > len(self.all_nodes) // 2:
                self.become_leader()

    def handle_request_vote(self, term, candidate_id, last_log_index, last_log_term):
        reply = {'term': self.term, 'vote_granted': False}
        if term < self.term:
            return reply
        if term > self.term:
            self.term = term
            self.state = 'follower'
            self.voted_for = None
            self.reset_timeout()
        last_my_term = self.get_log_term(self.get_last_log_index())
        if (self.voted_for is None or self.voted_for == candidate_id) and \
           (last_log_term > last_my_term or (last_log_term == last_my_term and last_log_index >= self.get_last_log_index())):
            self.voted_for = candidate_id
            self.reset_timeout()
            reply['vote_granted'] = True
        reply['term'] = self.term
        return reply

    def become_leader(self):
        self.state = 'leader'
        self.next_index = {peer: self.get_last_log_index() + 1 for peer in self.peers}
        self.match_index = {peer: 0 for peer in self.peers}
        self.send_heartbeats()

    def send_heartbeats(self):
        for peer in self.peers:
            threading.Thread(target=self.send_append_entries, args=(peer,)).start()

    def send_append_entries(self, peer):
        if self.state != 'leader':
            return
        ni = self.next_index.get(peer, 1)
        prev_log_index = ni - 1
        prev_log_term = self.get_log_term(prev_log_index)
        entries = self.log[ni - 1:] if ni - 1 < len(self.log) else []
        args = {
            'term': self.term,
            'leader_id': self.address,
            'prev_log_index': prev_log_index,
            'prev_log_term': prev_log_term,
            'entries': entries,
            'leader_commit': self.commit_index
        }
        data = json.dumps(args).encode()
        req = urllib.request.Request(peer + '/append_entries', data=data, method='POST')
        try:
            with urllib.request.urlopen(req, timeout=0.1) as response:
                reply = json.loads(response.read().decode())
                self.handle_append_reply(peer, reply, prev_log_index, len(entries))
        except:
            pass

    def handle_append_reply(self, peer, reply, prev_log_index, num_entries):
        if reply['term'] > self.term:
            self.term = reply['term']
            self.state = 'follower'
            self.voted_for = None
            self.reset_timeout()
            return
        if self.state != 'leader':
            return
        if reply['success']:
            self.match_index[peer] = prev_log_index + num_entries
            self.next_index[peer] = self.match_index[peer] + 1
            self.update_commit_index()
        else:
            self.next_index[peer] = max(1, self.next_index[peer] - 1)

    def update_commit_index(self):
        if self.state != 'leader':
            return
        matches = [self.match_index[peer] for peer in self.peers] + [len(self.log)]
        matches.sort(reverse=True)
        majority_index = matches[len(self.all_nodes) // 2]
        if majority_index > self.commit_index and self.get_log_term(majority_index) == self.term:
            self.commit_index = majority_index

    def handle_append_entries(self, term, leader_id, prev_log_index, prev_log_term, entries, leader_commit):
        reply = {'term': self.term, 'success': False}
        if term < self.term:
            return reply
        self.reset_timeout()
        if term > self.term:
            self.term = term
            self.voted_for = None
        self.state = 'follower'
        if prev_log_index > len(self.log):
            return reply
        if prev_log_index > 0 and self.get_log_term(prev_log_index) != prev_log_term:
            return reply
        # Match found, apply entries
        index = prev_log_index + 1
        i = 0
        while i < len(entries) and index <= len(self.log):
            if self.log[index - 1]['term'] != entries[i]['term']:
                self.log = self.log[:index - 1]
                break
            i += 1
            index += 1
        self.log.extend(entries[i:])
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log))
        reply['success'] = True
        reply['term'] = self.term
        return reply

if __name__ == '__main__':
    if len(sys.argv) < 2:
        print("Usage: python raft.py <port> <peer1> <peer2> ...")
        sys.exit(1)
    port = int(sys.argv[1])
    peers = sys.argv[2:]
    node = RaftNode(port, peers)
    print(f"Started node on port {port} with peers {peers}")
    while True:
        time.sleep(1)