// include the template
#include "tcp_mesh.h"
// socket stuff for tcp mesh
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h> // Needed for TCP_NODELAY
#include <arpa/inet.h>   // Needed for inet_pton
#include <sys/epoll.h>
#include <fcntl.h>
#include <cerrno>        // Needed to check EAGAIN and EINPROGRESS
#include <cstring> // For memcpy in send_message
#include <sys/timerfd.h> // for timer

using namespace std;


#define MAX_EVENTS 10
#define APPENDENTRIES 2
#define REQUESTVOTE 1
#define VOTEMSG 0
#define AERESPONSE 3
#define VOTERESPONSE 4

Network::Network(IApplicationLayerFunctions *a_layer) {
    this->raftLayer = a_layer;
    this->port = 0;
    this->reconnect_counter = 0;
}

// This is hadling messages recieved from others . it will take bytes and form a struct, and send to another process which handles raft
                    // whom i got bytes from   // the buffer
void Network::frame_send_message(int peer_fd, map<int, vector<uint8_t>>& mp) {

    vector<uint8_t>& peer_buffer = mp[peer_fd];

    while(peer_buffer.size() >= sizeof(MessageHeader)) {
        // neku oka message header ochindi

        int total_size = sizeof(MessageHeader);
        MessageHeader * head = (MessageHeader*) peer_buffer.data() ; 
        if ( peer_buffer.size() >= head->messagesize + sizeof(MessageHeader) ) {

            /*


            */
            if(head-> type == REQUESTVOTE) {
                // 1 means request vote : 
                total_size += sizeof(VoteRequest);
                VoteRequest* msg = (VoteRequest* )( peer_buffer.data() + sizeof(MessageHeader) );
                // Handle Message here
                raftLayer->onVoteRequest(msg);
            }
            else if(head -> type == APPENDENTRIES) {

                // 2 means append entries
                /* Here you will see that in msgheader msg length for 
                    append entries is sizeof(appendentries) + 
                    appendentries->entrycount * sizeof(entry) . so that this for loop wont crash
                */
                
                AppendEntries* ae = ( AppendEntries* ) (peer_buffer.data() + sizeof(MessageHeader) ) ;
                total_size += sizeof(AppendEntries) + ae->entrycount * sizeof(Entry);
                Entry* e = (Entry* )(peer_buffer.data() + sizeof(MessageHeader) + sizeof(AppendEntries)) ;
                // Handle the entry messages + AppendEntries RPC
                // this call is blocking for some reason, also its ok. why? find out.
                
                // handle
                this->raftLayer->onAppendEntryRequest(ae, e);

            }
            else if (head-> type == VOTERESPONSE) {

                total_size += sizeof(VoteResponse);
                VoteResponse* vm = (VoteResponse* )(peer_buffer.data() + sizeof(MessageHeader));
                this->raftLayer->onVoteResponse(vm);
            }
            else if (head->type == AERESPONSE) {
                // need to pars this shit also ahhdjsdlhdlkasdhkla jdlka jdlkajd kajsfuck this fickign project
                total_size += sizeof(AppendEntryResponse);
                AppendEntryResponse* res = (AppendEntryResponse* )(peer_buffer.data() + sizeof(MessageHeader));
                this->raftLayer->onAppendEntryResponse(res);

            }

            peer_buffer.erase(peer_buffer.begin(), peer_buffer.begin() + total_size);

            
        } 
        else {
            break;
        }

    }

}

void Network::start() {

    struct epoll_event readyQueue[MAX_EVENTS]; // Moved locally here

    while(1) {
        int n_Ready = epoll_wait(epoll_fd, readyQueue, MAX_EVENTS, -1);

        for (int i = 0; i < n_Ready; i++) {
            
            // CASE 0: STDIN Input
            if(readyQueue[i].data.fd == STDIN_FILENO) {
                string cmd;
                cin >> cmd;
                if (cmd == "SET") {
                    string key, val;
                    cin >> key >> val;
                    if (!raftLayer->Propose(1, key, val)) {
                        cout << " [!] I am not the leader!" << endl;
                    }
                } else if (cmd == "DELETE") {
                    string key;
                    cin >> key;
                    if (!raftLayer->Propose(2, key, "")) {
                        cout << " [!] I am not the leader!" << endl;
                    }
                } else if (cmd == "GET") {
                    string key;
                    cin >> key;
                    cout << raftLayer->Get(key) << endl;
                } else if (cmd == "LOG") {
                    raftLayer->PrintLog();
                } else if (cmd == "STATUS") {
                    raftLayer->PrintStatus();
                } else if (cmd == "HELP") {
                    cout << "Commands:" << endl;
                    cout << "  SET <key> <value>  - Set a key (leader only)" << endl;
                    cout << "  DELETE <key>       - Delete a key (leader only)" << endl;
                    cout << "  GET <key>          - Read a key (any node)" << endl;
                    cout << "  LOG                - Show raft log" << endl;
                    cout << "  STATUS             - Show node status" << endl;
                } else {
                    cout << " [!] Unknown command. Type HELP for usage." << endl;
                }
            }
            // CASE A: Someone is connecting to us
            else if(readyQueue[i].data.fd == server_fd) {

                struct sockaddr_in clientAddr; 
                socklen_t c_size = sizeof(clientAddr);
                int client_fd = accept(server_fd, (struct sockaddr*)&clientAddr, &c_size); 

                if (client_fd > 0) {
                    int client_flags = fcntl(client_fd, F_GETFL, 0);
                    fcntl(client_fd, F_SETFL, client_flags | O_NONBLOCK);
                    
                    // Disable Nagle's for the incoming connection too
                    int opt = 1;
                    setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

                    struct epoll_event event; // Fixed scope: declared locally here
                    event.events = EPOLLIN | EPOLLOUT | EPOLLET; 
                    event.data.fd = client_fd;
                    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &event);
                    
                    string ip = inet_ntoa(clientAddr.sin_addr);

                    // If we already have a connection to this IP (e.g. from reconnect_peers),
                    // close the old fd to prevent duplicate/orphaned connections.
                    if (ip_to_fd.count(ip) && ip_to_fd[ip] != client_fd) {
                        int old_fd = ip_to_fd[ip];
                        close(old_fd);
                        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, old_fd, NULL);
                        messages.erase(old_fd);
                        pending_bytes.erase(old_fd);
                        fd_to_ip.erase(old_fd);
                    }

                    ip_to_fd[ip] = client_fd;
                    fd_to_ip[client_fd] = ip;
                
                    cout << "Peer connected: " << ip << " on fd " << client_fd << endl;

                    
                }
            } 
            
            // TIMER CHECK: Must come BEFORE generic EPOLLIN, because timer_fd also fires EPOLLIN
            else if(readyQueue[i].data.fd == this->timer_fd ) {
                // election timer expired : 
                // read the fd to clear the event : 
                //cout << " Heartbeat sent " << endl;
                uint64_t expirations;
                // You read the timer to clear the event from epoll
                int s = read(this->timer_fd, &expirations, sizeof(expirations)); 

                if (s > 0 ) {
                    // Periodically attempt to reconnect dropped peers
                    this->reconnect_counter++;
                    if (this->reconnect_counter >= 40) {
                        this->reconnect_counter = 0;
                        this->reconnect_peers();
                    }
                    this->raftLayer->on_timer_expired();
                }
            }

            // CASE B: Data arrived on an existing connection
            else if((readyQueue[i].events & EPOLLIN) > 0 ){
                int peer_fd = readyQueue[i].data.fd;
                while(true) {
                    array<uint8_t, 1024> buff;
                    int msg_sz = read(peer_fd, buff.data(), buff.size());
                    
                    if(msg_sz > 0 ) {
                        messages[peer_fd].insert(
                            messages[peer_fd].end(), 
                            buff.begin(), 
                            buff.begin() + msg_sz
                        );
                        //cout << msg_sz << " Bytes read from FD: " << peer_fd << "\n"; 
                        frame_send_message(peer_fd, messages);
                    }
                    else if (msg_sz == -1) {
                        // Check if we just emptied the socket buffer
                        if (errno == EAGAIN || errno == EWOULDBLOCK) {
                            
                            break; // Successfully drained. Go back to epoll_wait.
                        } else {
                            // A genuine error occurred
                            string ip = fd_to_ip[peer_fd];
                            close(peer_fd);
                            epoll_ctl(epoll_fd, EPOLL_CTL_DEL, peer_fd, NULL);
                            messages.erase(peer_fd);
                            pending_bytes.erase(peer_fd);
                            // Only erase ip_to_fd if it still points to THIS fd
                            // (a newer connection may have replaced it)
                            if (ip_to_fd.count(ip) && ip_to_fd[ip] == peer_fd) {
                                ip_to_fd.erase(ip);
                            }
                            fd_to_ip.erase(peer_fd);
                            break;
                        }
                    }
                    else if (msg_sz == 0) { 
                        string ip = fd_to_ip[peer_fd];
                        close(peer_fd);
                        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, peer_fd, NULL);
                        messages.erase(peer_fd);
                        pending_bytes.erase(peer_fd);
                        // Only erase ip_to_fd if it still points to THIS fd
                        if (ip_to_fd.count(ip) && ip_to_fd[ip] == peer_fd) {
                            ip_to_fd.erase(ip);
                        }
                        fd_to_ip.erase(peer_fd);
                        break;
                    }
                }
            }   
            else if( (readyQueue[i].events & EPOLLOUT ) > 0) { // remember operator precedence

                int peer_fd = readyQueue[i].data.fd ;

                // Check if this is a non-blocking connect() completing.
                // SO_ERROR == 0 means success, != 0 means connection failed.
                int sock_err = 0;
                socklen_t err_len = sizeof(sock_err);
                getsockopt(peer_fd, SOL_SOCKET, SO_ERROR, &sock_err, &err_len);
                if (sock_err != 0) {
                    // Connection failed (e.g. ECONNREFUSED — peer is down)
                    string ip = fd_to_ip[peer_fd];
                    close(peer_fd);
                    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, peer_fd, NULL);
                    this->pending_bytes.erase(peer_fd);
                    messages.erase(peer_fd);
                    if (ip_to_fd.count(ip) && ip_to_fd[ip] == peer_fd) {
                        ip_to_fd.erase(ip);
                    }
                    fd_to_ip.erase(peer_fd);
                    continue;
                }

                // Connection is good — if this was a reconnect, ip_to_fd was already set
                vector<uint8_t>& bytes = this->pending_bytes[peer_fd];

                if (bytes.empty()) {
                    // Nothing to write, just remove EPOLLOUT interest
                    struct epoll_event ev;
                    ev.events = EPOLLIN | EPOLLET;
                    ev.data.fd = peer_fd;
                    epoll_ctl(this->epoll_fd, EPOLL_CTL_MOD, peer_fd, &ev);
                    continue;
                }

                int written = write(peer_fd, bytes.data(), bytes.size() );
                if (written < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        continue; // try again later;
                    } else {
                        // A genuine write error (e.g., broken pipe). 
                        string ip = fd_to_ip[peer_fd];
                        close(peer_fd);
                        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, peer_fd, NULL);
                        this->pending_bytes.erase(peer_fd);
                        messages.erase(peer_fd);
                        if (ip_to_fd.count(ip) && ip_to_fd[ip] == peer_fd) {
                            ip_to_fd.erase(ip);
                        }
                        fd_to_ip.erase(peer_fd);
                        continue; 
                    }
                }
                // else : we wrote SOMETHING : 
                bytes.erase(bytes.begin(), bytes.begin() + written);
                if(bytes.empty()) {
                    // if everything was written, then we dont need to be informed about : this write event anymore 
                    struct epoll_event ev;
                    ev.events = EPOLLIN | EPOLLET ;
                    ev.data.fd = peer_fd;
                    epoll_ctl(this->epoll_fd, EPOLL_CTL_MOD, peer_fd, &ev);

                    // if application layer needs something to write, it will register again. dont worry
                }
                

            }
        }
    }
}

void Network::start_connections(int port, string myIP_in, vector<string> ips_in) {

    server_fd = socket(AF_INET, SOCK_STREAM, 0); 

    int opt = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        cout << "setsockopt SO_REUSEADDR failed" << endl;
    }

    // Make server non-blocking
    int flags = fcntl(server_fd, F_GETFL, 0);
    fcntl(server_fd, F_SETFL, flags | O_NONBLOCK);
    
    // Server addr struct 
    struct sockaddr_in addr;
    addr.sin_family = AF_INET; 
    addr.sin_port = htons(port); 
    inet_pton(AF_INET, myIP_in.c_str(), &addr.sin_addr);

    if(bind(server_fd, (struct sockaddr*)&addr, sizeof(addr)) == -1) {
        cout << " Binding error " << endl;
        return; // Fixed: void function cannot return 0
    } 

    if(listen(server_fd, 10) == -1) { 
        cout << " Error Listening on socket" << endl;
        return; // Fixed: void function cannot return 0
    }
    cout << " Successfully listening on port " << port << endl;

    // Make connections

    ips = ips_in; 
    myIP = myIP_in;
    this->port = port;
 
    epoll_fd = epoll_create1(0); // Using the new class member variable

    struct epoll_event event;

    // CREATING A TIMER FD FOR TIMERS
    ////////////////////////////

    this->timer_fd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
    event.events = EPOLLIN | EPOLLET ;
    event.data.fd = this->timer_fd;

    epoll_ctl(this->epoll_fd, EPOLL_CTL_ADD, this->timer_fd, &event);
     
    ///////////////////////////


    event.events = EPOLLIN; // incoming alerts for the master socket
    event.data.fd = server_fd;
    
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, server_fd, &event) == -1) {
        cout << " epoll failed to register master socket " << endl;
        return; // Fixed: void function cannot return 0
    }

    // Register STDIN for CLI input
    struct epoll_event stdin_ev {};
    stdin_ev.events = EPOLLIN;
    stdin_ev.data.fd = STDIN_FILENO;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, STDIN_FILENO, &stdin_ev);

    // Single pipe between every 2 laptops 
    for(const string& ip : ips) {
        if(myIP > ip) {
            int out_fd = socket(AF_INET, SOCK_STREAM, 0); 
            
            struct sockaddr_in my_addr;
            my_addr.sin_family = AF_INET;
            my_addr.sin_port = 0; // Ephemeral port
            inet_pton(AF_INET, myIP.c_str(), &my_addr.sin_addr);
            bind(out_fd, (struct sockaddr*)&my_addr, sizeof(my_addr));

            
            // Disable Nagle's for the outgoing connection
            int opt = 1;
            setsockopt(out_fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

            int out_flags = fcntl(out_fd, F_GETFL, 0);
            fcntl(out_fd, F_SETFL, out_flags | O_NONBLOCK);

            struct sockaddr_in peer_addr;
            peer_addr.sin_family = AF_INET;
            peer_addr.sin_port = htons(port);
            inet_pton(AF_INET, ip.c_str(), &peer_addr.sin_addr); // put the ip address of who im connecting to 
            // connect ; 

            int res = connect(out_fd, (struct sockaddr*)&peer_addr, sizeof(peer_addr)); 

            if (res == 0 || (res == -1 && errno == EINPROGRESS)) {
                // Outgoing sockets NEED EPOLLOUT so we know when the handshake finishes
                event.events = EPOLLIN | EPOLLOUT | EPOLLET;
                event.data.fd = out_fd;
                epoll_ctl(epoll_fd, EPOLL_CTL_ADD, out_fd, &event);
                cout << " Dialing " << ip << "...\n";

                ip_to_fd[ip] = out_fd;
                fd_to_ip[out_fd] = ip;

            } else {
                close(out_fd);
            }

        }
    }
    
    this->setTimer(150); 
    start(); // Call internal method cleanly
   
}


// can be request vote or append entries.
void Network::sendAppendEntryRequest(string reciever_ip, AppendEntries* AE_Header, Entry* e) {

    if (ip_to_fd.find(reciever_ip) == ip_to_fd.end()) {
        return; // peer disconnected, reconnect_peers will handle it
    }
    int peer_fd = this->ip_to_fd[reciever_ip];

    MessageHeader header{};
    header.type = APPENDENTRIES;
    header.messagesize =  sizeof(AppendEntries) + AE_Header->entrycount * sizeof(Entry) ;
    // convert ae* msg to bytes. how? cast it to uint8_t ?

    uint8_t*  head_ptr = (uint8_t* )((MessageHeader* )&header) ;
    uint8_t*  ae_ptr = (uint8_t* ) AE_Header ;
    uint8_t*  e_ptr = (uint8_t* ) e ;

    vector<uint8_t> bytes;

    if(head_ptr != NULL) {
        bytes.insert( bytes.end(), head_ptr, head_ptr + sizeof(MessageHeader) ) ;
    }
    if(AE_Header != NULL) {
        bytes.insert( bytes.end(), ae_ptr , ae_ptr + sizeof(AppendEntries) );
    }
    if ( e != NULL && AE_Header != NULL && AE_Header->entrycount > 0 ) {

        bytes.insert( bytes.end(), e_ptr, e_ptr + AE_Header->entrycount * sizeof(Entry) ) ;
    }

    // attempt to write : 

    int written = write(peer_fd, bytes.data() , (int)bytes.size());

    if (written < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            written = 0; // Safe to buffer everything
        } else {
            // Fatal error! Peer probably disconnected. Do not buffer.
            return; 
        }
    }
    if( written == bytes.size() ) {
        return; // completed.
    }

    else{

        pending_bytes[peer_fd].insert( pending_bytes[peer_fd].end(), bytes.data() + written, bytes.data() + bytes.size()) ;
        
        struct epoll_event ev;
        ev.events = EPOLLIN | EPOLLOUT | EPOLLET ;
        ev.data.fd = peer_fd;
        epoll_ctl(this->epoll_fd, EPOLL_CTL_MOD, peer_fd, &ev);

    }   

}

void Network::sendVoteRequest(string recv_ip, VoteRequest* msg) {

    if (ip_to_fd.find(recv_ip) == ip_to_fd.end()) {
        return;
    }
    int peer_fd = ip_to_fd[recv_ip];

    MessageHeader header{};
    header.messagesize = sizeof(VoteRequest);
    header.type = REQUESTVOTE;

    uint8_t* head_ptr = (uint8_t* )((MessageHeader*)&header);
    uint8_t* rv_ptr = (uint8_t* ) msg;

    vector<uint8_t> packet;

    packet.insert(
        packet.end(), head_ptr, head_ptr + sizeof(MessageHeader)
    );
    packet.insert(
        packet.end(), rv_ptr, rv_ptr + sizeof(VoteRequest)
    );

    int written = write( peer_fd, packet.data(), packet.size() );
    if (written < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            written = 0; // Safe to buffer everything
        } else {
            // Fatal error! Peer probably disconnected. Do not buffer.
            return;
        }
    }

    if(written == packet.size()) {
        return;
    }
    else {
        // register fd for write, to epll
        pending_bytes[peer_fd].insert( pending_bytes[peer_fd].end(), packet.data() + written, packet.data() + packet.size()) ;

        struct epoll_event ev {};
        ev.events = EPOLLIN | EPOLLOUT | EPOLLET ;
        ev.data.fd = peer_fd;
        epoll_ctl(this->epoll_fd, EPOLL_CTL_MOD, peer_fd, &ev) ;

    }
}

void Network::setTimer(int ms) {
    struct itimerspec ts {};
    ts.it_value.tv_sec = ms / 1000;
    ts.it_value.tv_nsec = (ms % 1000) * 1000000;
    ts.it_interval.tv_sec = 0;   // dont repeat after the first call
    ts.it_interval.tv_nsec = 0; // ''
    timerfd_settime(this->timer_fd, 0, &ts, NULL);
}

void Network::sendVoteResponse(string recv_ip, VoteResponse *msg) {

    if (ip_to_fd.find(recv_ip) == ip_to_fd.end()) {
        return;
    }
    int peer_fd = ip_to_fd[recv_ip];
    struct MessageHeader header{};
    header.messagesize = sizeof(VoteResponse);
    header.type = VOTERESPONSE;

    uint8_t* head_ptr = (uint8_t* )((MessageHeader*)&header);
    uint8_t* rv_ptr = (uint8_t* ) msg;
    vector<uint8_t> packet;
    packet.insert(packet.end(), head_ptr, head_ptr + sizeof(MessageHeader));
    packet.insert(packet.end(), rv_ptr, rv_ptr + sizeof(VoteResponse));
    // attempt to write :
    int written = write( peer_fd, packet.data(), packet.size() );
    if (written < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            written = 0;
        }
        else {
            return;
        }
    }
    if(written == packet.size()) {
        return;
    }
    else {
        // register watchman for buffer

        struct epoll_event ev{};
        ev.events =  EPOLLIN | EPOLLOUT | EPOLLET ;
        ev.data.fd = peer_fd;
        epoll_ctl(epoll_fd, EPOLL_CTL_MOD, peer_fd, &ev);

        // write into the buffer

        pending_bytes[peer_fd].insert(pending_bytes[peer_fd].end(), packet.begin() + written , packet.end());

    }


}

void Network::sendAppendEntryResponse(string recv_ip, AppendEntryResponse *msg) {
    if (ip_to_fd.find(recv_ip) == ip_to_fd.end()) {
        return;
    }
    int peer_fd = ip_to_fd[recv_ip];
    MessageHeader header{};
    header.messagesize = sizeof(AppendEntryResponse);
    header.type = AERESPONSE;

    uint8_t* head_ptr = (uint8_t* )((MessageHeader*)&header);
    uint8_t* rv_ptr = (uint8_t* ) msg;
    vector<uint8_t> packet;
    packet.insert(packet.end(), head_ptr, head_ptr + sizeof(MessageHeader));
    packet.insert(packet.end(), rv_ptr, rv_ptr + sizeof(AppendEntryResponse));

    // attempt to write :
    int written = write( peer_fd, packet.data(), packet.size() );
    if (written < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            written = 0;
        }
        else {
            return;
        }
    }
    if(written == packet.size()) {
        return;
    }
    else {
        // register watchman for buffer

        struct epoll_event ev {};
        ev.events =  EPOLLIN | EPOLLOUT | EPOLLET ;
        ev.data.fd = peer_fd;
        epoll_ctl(epoll_fd, EPOLL_CTL_MOD, peer_fd, &ev);

        // write into the buffer

        pending_bytes[peer_fd].insert(pending_bytes[peer_fd].end(), packet.begin() + written , packet.end());

    }


}

void Network::reconnect_peers() {
    for (const string& ip : ips) {
        if (ip_to_fd.find(ip) != ip_to_fd.end()) {
            continue; // already connected (or pending connect)
        }

        int out_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (out_fd < 0) continue;

        // Bind to our own IP (so the peer sees the right source address)
        struct sockaddr_in my_addr{};
        my_addr.sin_family = AF_INET;
        my_addr.sin_port = 0; // Ephemeral port
        inet_pton(AF_INET, myIP.c_str(), &my_addr.sin_addr);
        bind(out_fd, (struct sockaddr*)&my_addr, sizeof(my_addr));

        // Disable Nagle's
        int opt = 1;
        setsockopt(out_fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

        // Non-blocking
        int out_flags = fcntl(out_fd, F_GETFL, 0);
        fcntl(out_fd, F_SETFL, out_flags | O_NONBLOCK);

        struct sockaddr_in peer_addr{};
        peer_addr.sin_family = AF_INET;
        peer_addr.sin_port = htons(this->port);
        inet_pton(AF_INET, ip.c_str(), &peer_addr.sin_addr);

        int res = connect(out_fd, (struct sockaddr*)&peer_addr, sizeof(peer_addr));
        if (res == 0) {
            // Immediate connection success (unlikely with non-blocking, but handle it)
            struct epoll_event event{};
            event.events = EPOLLIN | EPOLLOUT | EPOLLET;
            event.data.fd = out_fd;
            epoll_ctl(epoll_fd, EPOLL_CTL_ADD, out_fd, &event);
            ip_to_fd[ip] = out_fd;
            fd_to_ip[out_fd] = ip;
            cout << "[RECONNECT] Reconnected to " << ip << endl;
        } else if (res == -1 && errno == EINPROGRESS) {
            // Connection pending — register for EPOLLOUT so the SO_ERROR check
            // in the epoll loop will confirm or reject the connection.
            // Add to maps now so the EPOLLOUT handler can find the IP for cleanup.
            struct epoll_event event{};
            event.events = EPOLLIN | EPOLLOUT | EPOLLET;
            event.data.fd = out_fd;
            epoll_ctl(epoll_fd, EPOLL_CTL_ADD, out_fd, &event);
            ip_to_fd[ip] = out_fd;
            fd_to_ip[out_fd] = ip;
            // Don't print anything — EPOLLOUT handler will confirm or clean up
        } else {
            // Immediate failure (e.g. ENETUNREACH)
            close(out_fd);
        }
    }
}
