#include "Server.h"
#include <iostream>
#include <string>

int main(int argc, char* argv[]) {
    ServerConfig config;
    config.listeningPort = 8080;
    config.numWorkerThreads = 4;
    config.maxQueueCapacity = 15;
    config.agingThresholdMs = 400;
    config.totalSystemMemory = 20;
    config.useMLFQ = true; // Default: MLFQ mode

    // Allow switching between MLFQ and FCFS via command-line flag
    if (argc > 1 && std::string(argv[1]) == "--fcfs") {
        config.useMLFQ = false;
    }

    RTCrmServer server(config);
    if (!server.start()) {
        return 1;
    }

    return 0;
}