
#include "raft_node.h"
#include "tcp_mesh.h"
using namespace std;
#include<random>
int main(int argc, char* argv[]) {
    if (argc < 4) {
        cout << "Usage: ./main <my_ip> <my port> <peer_ip_1> <peer_ip_2> ..." << endl;
        return 1;
    }

    string my_ip = argv[1];
    int myport = atoi(argv[2]);
    vector<string> peer_ips;
    for (int i = 3; i < argc; i++) {
        peer_ips.push_back(argv[i]);
    }

    Network net(nullptr);
    RaftNode app(&net);
    net.setRaftLayer(&app);
    app.init(my_ip, peer_ips);
    net.start_connections(myport, my_ip, peer_ips);

    while(1) {
        sleep(1);
    }
}