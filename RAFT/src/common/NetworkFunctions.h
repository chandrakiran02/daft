//
// Created by chandrakiran on 4/30/26.
//

#ifndef RAFT_IHANDLERNETWORK_H
#define RAFT_IHANDLERNETWORK_H
#include "raft_messages.h"
#include "parser.h"
class INetworkLayerFunctions {
public:
    virtual ~INetworkLayerFunctions() = default;

    // Voting related :

    virtual void sendVoteRequest(string recv, VoteRequest* req) = 0;
    virtual void sendVoteResponse(string recv_ip,  VoteResponse* resp) = 0;

    // Append entry related :

    virtual void sendAppendEntryRequest(string v, AppendEntries* AE_Header, Entry* e) = 0;
    virtual void sendAppendEntryResponse(string recv_ip, AppendEntryResponse* msg) = 0;

    // setting Timer:
    virtual void setTimer(int ms) = 0;


};

#endif //RAFT_IHANDLERNETWORK_H