//
// Created by chandrakiran on 4/28/26.
//

#ifndef RAFT_PARSER_H
#define RAFT_PARSER_H

#include<bits/stdc++.h>

class parser {
    public:
        static uint32_t get_octet (string& ip) {
            string s;
            for (int i = ip.size() - 1; i >= 0; i--) {
                if (ip[i] == '.') {
                    break;
                }
                s.push_back(ip[i]);
            }
            reverse(s.begin(), s.end());
            return stoi(s);
        }
        static string ip_parse(int id) {
            // For local testing on loopback interfaces
            return "127.0.0." + to_string(id);
        }
};


#endif //RAFT_PARSER_H
