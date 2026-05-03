//
// Created by chandrakiran on 4/30/26.
//
#include "raft_messages.h"
#ifndef RAFT_INTERFACE_H
#define RAFT_INTERFACE_H

// used by network layer to send stuff to Application Layer

class IApplicationLayerFunctions {
public:
    virtual ~IApplicationLayerFunctions() = default;
    // Voting related :
    virtual void onVoteRequest(VoteRequest* rv) = 0;
    virtual void onVoteResponse(VoteResponse* msg) =0 ;

    // Append entry related :
    virtual void onAppendEntryRequest(AppendEntries* ae, Entry* e) = 0;
    virtual void onAppendEntryResponse(AppendEntryResponse* res) = 0;

    // Timer related events :
    virtual void on_timer_expired() = 0;

    // Client Commands:
    virtual bool Propose(uint8_t op_type, string key, string value) = 0;
    virtual string Get(string key) = 0;
    virtual void PrintLog() = 0;
    virtual void PrintStatus() = 0;

};

#endif //RAFT_INTERFACE_H
