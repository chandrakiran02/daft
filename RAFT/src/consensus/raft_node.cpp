#include "raft_node.h"
#include "../common/parser.h"
#include<bits/stdc++.h>
#include <fstream>

RaftNode::RaftNode(INetworkLayerFunctions* net) {
    this->network = net;
    this->current_term = 0;
    this->votedFor = -1;
    this->commitLength = 0;
    this->state = RaftState::FOLLOWER;
    this->votesReceived = 0;
    this->currentLeaderId = -1;
    this->heartbeat_ms = 50; // Must be << election timeout (150-300ms)
}

void RaftNode::init(string my_ip, vector<string> peer_ips) {
    this->nodeid = parser::get_octet(my_ip);
    this->peer_ips = peer_ips;
    this->recover_state();
    //this->reset_election_timer();
}

void RaftNode::recover_state() {
    string filename = "raft_state_" + to_string(this->nodeid) + ".bin";
    std::ifstream file(filename, std::ios::binary);
    if (!file.is_open()) {
        cout << "No persistent state found. Starting fresh." << endl;
        return;
    }

    // AND WHATEVER THE FUCK CLAUDE WROTE HERE T_T
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Validate each read — file could be truncated/corrupt (e.g. 0 bytes)
    
    if (!file.read(reinterpret_cast<char*>(&this->current_term), sizeof(this->current_term))) {
        cerr << "Corrupt state file (could not read term). Starting fresh." << endl;
        this->current_term = 0;
        file.close();
        return;
    }
    if (!file.read(reinterpret_cast<char*>(&this->votedFor), sizeof(this->votedFor))) {
        cerr << "Corrupt state file (could not read votedFor). Starting fresh." << endl;
        this->current_term = 0;
        this->votedFor = -1;
        file.close();
        return;
    }
    
    size_t log_size = 0;
    if (!file.read(reinterpret_cast<char*>(&log_size), sizeof(log_size))) {
        cerr << "Corrupt state file (could not read log size). Starting fresh." << endl;
        this->current_term = 0;
        this->votedFor = -1;
        file.close();
        return;
    }

    // Sanity check: reject absurdly large log sizes (corrupt file)
    if (log_size > 1000000) {
        cerr << "Corrupt state file (log_size=" << log_size << " is too large). Starting fresh." << endl;
        this->current_term = 0;
        this->votedFor = -1;
        file.close();
        return;
    }

    this->log.resize(log_size);
    if (log_size > 0) {
        if (!file.read(reinterpret_cast<char*>(this->log.data()), log_size * sizeof(Entry))) {
            cerr << "Corrupt state file (could not read log entries). Starting fresh." << endl;
            this->current_term = 0;
            this->votedFor = -1;
            this->log.clear();
            file.close();
            return;
        }
    }
    file.close();
    cout << "Recovered state from disk (term: " << current_term << ", votedFor: " << votedFor << ", log size: " << log_size << ")" << endl;
    ///////////////////////////////////////////////////////////////////////////////////////////////////////
}
// AND CLIUD
void RaftNode::persist_state() {
    string filename = "raft_state_" + to_string(this->nodeid) + ".bin";
    std::ofstream file(filename, std::ios::binary | std::ios::trunc);
    if (!file.is_open()) {
        cerr << "Failed to open file for persisting state!" << endl;
        return;
    }

    file.write(reinterpret_cast<const char*>(&this->current_term), sizeof(this->current_term));
    file.write(reinterpret_cast<const char*>(&this->votedFor), sizeof(this->votedFor));
    
    size_t log_size = this->log.size();
    file.write(reinterpret_cast<const char*>(&log_size), sizeof(log_size));
    if (log_size > 0) {
        file.write(reinterpret_cast<const char*>(this->log.data()), log_size * sizeof(Entry));
    }
    file.close();
}

void RaftNode::commit(Entry e) {
    if (e.op_type == 0) return; // no-op entry, skip state machine apply
    string key(e.key);
    string val(e.value);
    if (e.op_type == 1) { // SET
        kv_store[key] = val;
        cout << "COMMITTED: SET " << key << " = " << val << endl;
    } else if (e.op_type == 2) { // DELETE
        kv_store.erase(key);
        cout << "COMMITTED: DELETE " << key << endl;
    }
}

bool RaftNode::Propose(uint8_t op_type, string key, string value) {
    if (this->state != RaftState::LEADER) {
        return false;
    }
    cout << "\n[+] PROPOSING COMMAND: " << (op_type == 1 ? "SET " : "DELETE ") << key << " " << value << endl;
    Entry e;
    e.term = this->current_term;
    e.op_type = op_type;
    strncpy(e.key, key.c_str(), sizeof(e.key) - 1);
    e.key[sizeof(e.key) - 1] = '\0';
    strncpy(e.value, value.c_str(), sizeof(e.value) - 1);
    e.value[sizeof(e.value) - 1] = '\0';
    
    this->log.push_back(e);
    this->persist_state();
    this->send_heart_beat(); // Trigger immediate replication
    return true;
}


void RaftNode::reset_election_timer() {
    int ms = 150 + rand()%151 ; // 150-300ms
    this->network->setTimer(ms); // why the fuck even is the abstraction necessary bro keep it simple nikka
}

void RaftNode::start_election() {

    this->current_term++;
    this->state = RaftState::CANDIDATE;
    this->votedFor = this->nodeid;
    this->votesReceived = 1;
    this->persist_state();
    
    cout << "ELECTION TIMEOUT! Starting election for Term " << this->current_term << endl;

    VoteRequest rpc;
    rpc.current_term = this->current_term;
    rpc.cId = this->nodeid;
    rpc.logLength = this->log.size();
    if (log.empty()) {
        rpc.lastLogTerm = 0;
    }
    else {
        rpc.lastLogTerm = (this->log.back()).term ;
    }
    //   blast and start election timer

    for (auto& peer_ip : this->peer_ips) {
        this->network->sendVoteRequest(peer_ip, &rpc);
    }


    // start timer :
    this->reset_election_timer();
}


void RaftNode::send_heart_beat() {
    // send empty append entries struct and start 50ms periodic timer.

    if (this->state == RaftState::LEADER) {
        for (string& ip : this->peer_ips) {
            this->ReplicateLog(this->nodeid, ip);
        }
    }
    // restart the timer or wotever
    this->network->setTimer(this->heartbeat_ms);

}

void RaftNode::on_timer_expired() {
    if (this->state == RaftState::FOLLOWER || this->state == RaftState::CANDIDATE) {
        this->start_election();
    }
    if(this->state == RaftState::LEADER) {
        this->send_heart_beat() ;
    }
}


void RaftNode::AppendEntryToLog(int prefixLen, int leaderCommit, Entry* e , int entryCount) { // pakka append, but some issues

    if (entryCount > 0 && this->log.size() > prefixLen) {
        int index = min((int)log.size() , prefixLen + entryCount) - 1; // get to the last log to compare
        if (this->log[index].term != e[index - prefixLen].term) {
            // upto prefxlen cuz terms dont match on the suffix and the log
            // upto prefix , logs of me and leader match, but after that some dont. so set mine to leaders log (uptill where our logs match)

            // i.e delete some logs brah

            while (!this->log.empty() && this->log.size() > prefixLen) {
                log.pop_back();
            }
        }
    }
    // then after prefixlen onwards  , push them into log
    if (prefixLen + entryCount > this->log.size() ) {
        for (int i = this->log.size()  - prefixLen; i < entryCount; i++) {
            log.push_back(e[i]);
        }
        this->persist_state();
    }
    // if there are uncommited log entries then commit them
    if (leaderCommit > this->commitLength) {
        for (int i = this->commitLength; i < leaderCommit && i < (int)this->log.size(); i++) {
            this->commit(this->log[i]);
        }
        this->commitLength = leaderCommit;
    }

}
void RaftNode::ReplicateLog( int leaderId, string followerIp ) {

    int prefixLength = this->sentLength[followerIp];
    AppendEntries ae;
    ae.lastLogTerm = prefixLength > 0 ? log[prefixLength - 1].term : 0;
    ae.prefixLength = prefixLength;
    ae.entrycount = this->log.size() - prefixLength;
    ae.leaderid = leaderId;
    ae.term = this->current_term;
    ae.commitLength = this->commitLength;

    Entry* e = NULL;
    if (ae.entrycount > 0) {
        e = &this->log[prefixLength];
    }
    this->network->sendAppendEntryRequest(followerIp, (AppendEntries*)&ae , e);

}

void RaftNode::onAppendEntryRequest(AppendEntries* ae, Entry* e)  {

    int leaderId = ae->leaderid;
    int term = ae->term;
    int prefixLen = ae->prefixLength;
    int prefixTerm = ae->lastLogTerm;
    int leaderCommit = ae->commitLength;

    if (term > this->current_term) {
        this->current_term = term;
        this->votedFor = -1;
        this->votesReceived = 0;
        this->persist_state();
    }
    if (term == this->current_term) {
        this->state = RaftState::FOLLOWER;
        this->currentLeaderId = leaderId;
        this->reset_election_timer();
    }

    /*
     * leader sends his assumed prefix that he assumes is already replicated, and a suffix of entries
     * we want to ensure that the prefix dosent exceed our log length. i.e leader's assumption that upto prefixlen
     * has already been replicated is wrong, so we can notify him about that
     */
    bool logOk = (this->log.size() >= prefixLen ) && (prefixLen == 0 || prefixTerm == this->log[prefixLen - 1].term) ;
    AppendEntryResponse res;
    if (term == this->current_term && logOk) {

        this->AppendEntryToLog(prefixLen, leaderCommit, e, ae->entrycount);
        int ack = prefixLen + ae->entrycount ;
        res.current_term = this->current_term;
        res.nodeid = this->nodeid;
        res.success = true;
        res.ack = ack; // ack is how much is my log length !

        this->network->sendAppendEntryResponse(parser::ip_parse(leaderId), (AppendEntryResponse*)&res) ;
    }
    else {
        res.ack = 0;
        res.current_term = this->current_term;
        res.nodeid = this->nodeid;
        res.success = false;

        this->network->sendAppendEntryResponse(parser::ip_parse(leaderId), (AppendEntryResponse*)&res);
    }

}



void RaftNode::commitLogEntries() {

    // naa binary search modda bi pani chestalaed

    // Per RAFT §5.4.2: A leader can only directly commit entries from its own term.
    // BUT once a current-term entry at index N is committed, ALL entries 0..N
    // are committed (the leader's log is authoritative).
    //
    // Strategy: search BACKWARDS from the end of the log for the highest index
    // that (a) is from the current term and (b) has majority acknowledgment.
    // Then commit everything from commitLength up to that index.

    int totalNodes = this->peer_ips.size() + 1; // peers + self
    int majority = totalNodes / 2 + 1;

    int maxCommittable = -1;

    for (int idx = (int)this->log.size() - 1; idx >= (int)commitLength; idx--) {
        if (this->log[idx].term != this->current_term) continue;

        int ackCount = 1; // leader itself always has the entry
        for (auto& x : ackedLength) {
            if ((int)x.second > idx) {
                ackCount++;
            }
        }
        if (ackCount >= majority) {
            maxCommittable = idx;
            break; // found the highest, no need to look further
        }
    }

    // Commit everything from current commitLength up to maxCommittable (inclusive)
    if (maxCommittable >= (int)commitLength) {
        for (int i = commitLength; i <= maxCommittable; i++) {
            this->commit(this->log[i]);
        }
        commitLength = maxCommittable + 1;
    }
}

void RaftNode::onAppendEntryResponse(AppendEntryResponse *res) {
    if (res->current_term == this->current_term && this->state == RaftState::LEADER) {
        if ( res->success && res->ack >= ackedLength[parser::ip_parse(res->nodeid)] ) {
            sentLength[parser::ip_parse(res->nodeid)] = res->ack;
            ackedLength[parser::ip_parse(res->nodeid)] = res->ack;
            this->commitLogEntries();
        }
        else if (sentLength[parser::ip_parse(res->nodeid)] > 0) {
            sentLength[parser::ip_parse(res->nodeid)] -= 1;
            ReplicateLog(this->nodeid, parser::ip_parse(res->nodeid));
        }
    }
    else if (this->current_term < res->current_term) {
        this->current_term = res->current_term;
        this->state = RaftState::FOLLOWER;
        this->votedFor = -1;
        this->persist_state();
        // since im converted to follower, restart election timer.
        this->reset_election_timer();
    }
}

void RaftNode::onVoteResponse(VoteResponse* msg) {
    bool granted = msg->success;
    int voterId = msg->nodeId;
    uint32_t term = msg->current_term;

    if (this->state == RaftState::CANDIDATE && (term == this->current_term) && granted) {
        this->votesReceived++;
        if (this->votesReceived >= peer_ips.size()/2 +1 ) {
            this->state = RaftState::LEADER;
            this->currentLeaderId = this->nodeid;
            cout << "\n I AM THE NEW LEADER FOR TERM " << this->current_term << "!" << endl;
            for (string& ip : this->peer_ips) {
                sentLength[ip] = this->log.size();
                ackedLength[ip] = 0;
            }
            // Append a no-op entry for this term so previous-term entries can be committed (RAFT §5.4.2)
            Entry noop{};
            noop.term = this->current_term;
            noop.op_type = 0; // 0 = no-op
            memset(noop.key, 0, sizeof(noop.key));
            memset(noop.value, 0, sizeof(noop.value));
            this->log.push_back(noop);
            this->persist_state();
            this->send_heart_beat();
        }

    }
    else if (term > this->current_term) { // my term is lowr, so step down to follower.
        this->current_term = term;
        this->state = RaftState::FOLLOWER ;
        this->votedFor = -1;
        this->persist_state();
        // i stepped down from candidate to follower. so restart timer
        this->reset_election_timer();
    }

}


void RaftNode::onVoteRequest(VoteRequest* req) {
    uint32_t cTerm = req->current_term;
    int cId = req->cId;
    uint32_t cLogLength = req->logLength;
    uint32_t cLogTerm = req->lastLogTerm;

    if (cTerm > this->current_term) {
        this->current_term = cTerm;
        this->state = RaftState::FOLLOWER;
        this->votedFor = -1;
        this->persist_state();
    }

    uint32_t lastLogTerm = 0;
    if (this->log.size() > 0) {
        lastLogTerm = this->log.back().term;
    }

    bool logOk = (cLogTerm > lastLogTerm) || ((cLogTerm == lastLogTerm) && (cLogLength >= this->log.size()));

    VoteResponse reply;
    reply.current_term = this->current_term;
    reply.nodeId = this->nodeid;
    reply.success = true;

    if (cTerm >= this->current_term && logOk && (this->votedFor == -1 || this->votedFor == cId)) {
        this->votedFor = cId;
        this->persist_state();
        reply.success = true;
    }
    else {
        reply.success = false;
    }

    VoteResponse* ptr = &reply;

    this->network->sendVoteResponse(parser::ip_parse(cId), ptr);


}

// get command
string RaftNode::Get(string key) {
    auto it = kv_store.find(key);
    if (it != kv_store.end()) {
        return it->second;
    }
    return "(nil)";
}

// ADDTIONAL SHIT BY CLAUDE (GOOD SHIT)
void RaftNode::PrintLog() {
    cout << "=== RAFT LOG (size=" << log.size() << ", committed=" << commitLength << ") ===" << endl;
    for (int i = 0; i < (int)log.size(); i++) {
        string op = (log[i].op_type == 1) ? "SET" : "DEL";
        string committed = (i < (int)commitLength) ? " [COMMITTED]" : " [pending]";
        cout << "  [" << i << "] term=" << log[i].term
             << " " << op << " " << log[i].key;
        if (log[i].op_type == 1) {
            cout << " = " << log[i].value;
        }
        cout << committed << endl;
    }
    if (log.empty()) {
        cout << "  (empty)" << endl;
    }
    cout << "================================================" << endl;
}

void RaftNode::PrintStatus() {
    string role;
    if (state == RaftState::LEADER) role = "LEADER";
    else if (state == RaftState::FOLLOWER) role = "FOLLOWER";
    else role = "CANDIDATE";

    cout << "=== NODE STATUS ===" << endl;
    cout << "  Node ID:       " << nodeid << " (127.0.0." << nodeid << ")" << endl;
    cout << "  Role:          " << role << endl;
    cout << "  Term:          " << current_term << endl;
    cout << "  Voted For:     " << votedFor << endl;
    cout << "  Log Length:    " << log.size() << endl;
    cout << "  Commit Index:  " << commitLength << endl;
    cout << "  Leader ID:     " << currentLeaderId << endl;
    cout << "  KV Store Size: " << kv_store.size() << endl;
    if (!kv_store.empty()) {
        cout << "  KV Contents:" << endl;
        for (auto& kv : kv_store) {
            cout << "    " << kv.first << " = " << kv.second << endl;
        }
    }
    cout << "===================" << endl;
}
