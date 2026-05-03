#pragma once
#include <functional>
#include <map>
#include <string>
#include <vector>
#include <unordered_map>

#include "ApplicationLayerFunctions.h"
#include "../common/raft_messages.h"
#include "NetworkFunctions.h"
using namespace std ;


enum class RaftState {

    FOLLOWER, 
    CANDIDATE, 
    LEADER

};


class RaftNode : public IApplicationLayerFunctions {

private :

    INetworkLayerFunctions* network;
    // persist these
    uint32_t current_term;
    int votedFor; //  persist becs u once u restart you shouldnt vote for another in the same term

    vector<Entry> log;
    unordered_map<string, string> kv_store; // The state machine

    // in memory :

    vector<string> peer_ips;
    RaftState state;
    uint32_t commitLength;       // Highest log entry known to be committed here
    int votesReceived;            // Tracks votes during a CANDIDATE phase


    // for leader

    int nodeid; // ID IS LAST OCTET OF IPV4 . Explicitly parse to IP before sending to network layer PLSPLSPLSPSLPSLS
    int currentLeaderId;

    // For log matching?
    // ip       // len
    map<string, uint32_t> sentLength; // the prefix i think the follower replicated upto?
    map<string, uint32_t> ackedLength; // upto where the follower replicated the log ?
    


    // wakie takies to communicate with Network's functions..
                        // to ip:   
    // delete this shit later, use polymorphysm

    //
    // //
    // function<void(string, AppendEntries* , Entry*  )> send_AppendEntryRequest; // init in main.cpp
    // function<void(string&, VoteRequest* )> send_VoteRequest;
    // function<void(int)> reset_network_timer;
    // this is set in main.cpp , binds the tcpmesh class's reset timer to this class

    void start_election();


public : 

    int heartbeat_ms ;


    RaftNode(INetworkLayerFunctions* s);
    void init(string my_ip, vector<string> peer_ips);
    void recover_state();
    void persist_state();
    void commit(Entry e);
    bool Propose(uint8_t op_type, string key, string value);


    void reset_election_timer(); // for using the private function that network gave me.
    void send_heart_beat();
    void on_timer_expired() override;


    void onVoteRequest( VoteRequest* rv) override ; // functions that network layer calls the structs to application layer
    void onVoteResponse(VoteResponse* msg) override; // handlling that struct that came to me
    //void send_VoteResponse(int id, VoteResponse* msg) ; // i want to send a vote resoponse to someone

    // For append entries :

    void onAppendEntryRequest(AppendEntries* ae, Entry* e) override ; // application layer handler..
    void onAppendEntryResponse(AppendEntryResponse* res) override; //
    //void sendAppendEntryResponse(AppendEntryResponse* res) ; //

    // append entries specific :
    void ReplicateLog(int leaderID, string followerIP); // function that above function uses
    void AppendEntryToLog(int prefixLen, int leaderCommit, Entry* suffix, int entryCount) ; //
    void commitLogEntries();

    // Client read + debug:
    string Get(string key) override;
    void PrintLog() override;
    void PrintStatus() override;

};