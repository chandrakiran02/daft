#pragma once

#include "../common/raft_messages.h"

#include <iostream>
#include <vector>
#include <string>
#include <map>
#include <array>
#include <functional>
#include <unistd.h>

#include "../common/NetworkFunctions.h"
#include "../common/ApplicationLayerFunctions.h"

using namespace std;

class Network : public INetworkLayerFunctions {
    
private :

    IApplicationLayerFunctions* raftLayer;
    string myIP;
    map<int, vector<uint8_t>> messages; 
    map<int, string> fd_to_ip;
    map<string, int> ip_to_fd; 
    vector<string> ips;
    map<int, vector<uint8_t>> pending_bytes;
    int server_fd;
    int timer_fd;
    int epoll_fd;
    int port;
    int reconnect_counter;
    void start() ;
    void frame_send_message(int peer_fd, map<int, vector<uint8_t>>& mp) ;
    void reconnect_peers();

    // function<void()> on_timer_expired;
    // std::function<void(VoteRequest*)> on_request_vote ;
    // std::function<void(AppendEntries*, Entry*)> on_append_entries ;
    // function<void(VoteResponse*)> on_vote_response;
    // function<void(AppendEntryResponse* )> on_ae_reply ;

public:
    Network(IApplicationLayerFunctions* a_layer) ; // implement in .cpp
    void setRaftLayer(IApplicationLayerFunctions* a_layer) { raftLayer = a_layer; }

    void start_connections(int port , string my_ip, vector<string> peer_ips);

    // Append entry functions :
    void sendAppendEntryRequest(string reciever_ip, AppendEntries* AE_Header, Entry* e) override;
    void sendAppendEntryResponse(string recv_ip, AppendEntryResponse *msg) override;

    // Voting functions :
    void sendVoteRequest(string recv_ip, VoteRequest* msg) override;
    void sendVoteResponse(string recv_ip, VoteResponse* msg) override;


    //void set_callbacks( // initialised from raftnode. these are the functions in raftnode class that should be callable from tcpmesh. because we want related things in their place..

    //     std::function<void( VoteRequest*)> rv_cb,  // is called by network upon getting a struct.
    //     std::function<void( AppendEntries*, Entry*)> ae_cb, // is called by network upon getting a struct...
    //     std::function<void()> timer_cb,  // what happens if timer expires? network should notify raftnode that it expired using this function thats in raft node brioefaioshdlkashdlaskjdlask
    //     function<void(VoteResponse*)> vm_cb,
    //     function<void(AppendEntryResponse* )> ae_reply_cb
    // ) {
    //     this->on_request_vote = rv_cb;
    //     this->on_append_entries = ae_cb;
    //     this->on_timer_expired = timer_cb;
    //     this->on_vote_response = vm_cb;
    //     this->on_ae_reply = ae_reply_cb;
    // }

    void setTimer(int ms) override ; // to raftnode.. i pass this to a wrapper and that wrapper gets pasted to functor in raft node.. that functor is private, and has another method which indirectly calls its private functor in raft_node.h
    // will this app even fucking work ?
    
};