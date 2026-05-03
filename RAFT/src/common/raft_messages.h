#include<string>
using namespace std;

#pragma once 
// so that it dosent throw redifinitation errors (yes)

#include<cstdint> // for uint32_t
#pragma pack(push, 1)
struct MessageHeader {
    int type; // 1 means request vote, 2 means append entries etc...
    int messagesize; // total msg = messagesize + headersize
};



struct AppendEntries {
    // leader sends append entries header followed by entry structs
    // [MSGHEADER] + [AppendEntries] + [Entry 1] + [Entry 2] + ....

    // DOnt put vector here cuz vector is just reference to memory anta. send structs each for each entry
    uint32_t term; // leader term (current)
    uint32_t entrycount; // 0 just for heartbeat, >0 if there are entries to append. send them after this struct

    // for log matching 
    uint32_t prefixLength;
    uint32_t lastLogTerm;

    uint32_t commitLength; // leader's commit index ig?
    uint32_t leaderid; // nduku? evadu leader ani clients ki tlayala? // stores the last octet of ip only.
    // i put this like last octet of ip because otherwise, strng wont work. weird shit


};


struct AppendEntryResponse {
    int nodeid; // node id of sender not leader bro
    int current_term;
    int ack;
    bool success;
    // i font fucnking care if this shit is int or unsigned it bro i just want ths tshit to be ficnong done braj omhg\

};
struct Entry {
    // log can be thought as vector of entry structs . index is vector idx 
    uint32_t term;
    uint8_t op_type; // 1 for SET, 2 for DELETE
    char key[32];
    char value[64];
};
struct VoteRequest {

    uint32_t current_term; // sender term (mine)
    // removed cand_id cuz why tf would u use that? // cand id is last octet (0..255) of his ip. we assuned that all are in same cluster so same network addr, atmax 255 devices in cluster:)

    // for checking wheather log is uptodate are not :
    uint32_t logLength; // mine
    uint32_t lastLogTerm; // mine

    int cId;
};
struct VoteResponse {
    uint32_t current_term; // term of the voter
    int nodeId; // last octet of voter's IP (same convention as other structs)
    bool success;
};



#pragma pack(pop)