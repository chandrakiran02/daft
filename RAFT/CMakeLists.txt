cmake_minimum_required(VERSION 3.20)
project(RAFT)

set(CMAKE_CXX_STANDARD 14)

include_directories(src/common)
include_directories(src/consensus)
include_directories(src/network)

add_executable(RAFT
        src/common/raft_messages.h
        src/consensus/raft_node.cpp
        src/consensus/raft_node.h
        src/network/tcp_mesh.cpp
        src/network/tcp_mesh.h
        src/main.cpp
        src/common/parser.h
        src/common/ApplicationLayerFunctions.h
        src/common/ApplicationLayerFunctions.h
)
